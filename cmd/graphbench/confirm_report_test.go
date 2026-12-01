// Copyright 2026 Specter Ops, Inc.
//
// Licensed under the Apache License, Version 2.0
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// TestBuildConfirmationReportClassifiesFreshMatchedP95 verifies that distinct predecessor and candidate binaries with a measurable P95 increase produce a comparable causal confirmation.
func TestBuildConfirmationReportClassifiesFreshMatchedP95(t *testing.T) {
	left := []CaseResult{confirmationRecord("alert", "predecessor", "binary-a", 10*time.Millisecond)}
	right := []CaseResult{confirmationRecord("alert", "candidate", "binary-b", 13*time.Millisecond)}
	stampPairedEvidence(left, right, 20)

	report, err := buildConfirmationReport(left, right, testAAReportForRecords(t, left), ConfirmationOptions{
		Seed:           7,
		Confidence:     0.95,
		BootstrapCount: 100,
		CaseNames:      []string{"alert"},
	})

	require.NoError(t, err)
	require.Equal(t, "causal_confirmation", report.Kind)
	require.Equal(t, "confirmed", report.Cases[0].P95.Classification)
	require.Equal(t, 3*time.Millisecond, report.Cases[0].P95.AbsoluteChange.Estimate)
	require.True(t, report.Cases[0].Comparable)
	require.False(t, report.PromotionEligible)
}

// TestBuildConfirmationReportRecognizesSameBinaryBlockAA verifies that identical binaries are classified as a reload control and clear a non-inferior result.
func TestBuildConfirmationReportRecognizesSameBinaryBlockAA(t *testing.T) {
	left := []CaseResult{confirmationRecord("control", "block-a", "same", 10*time.Millisecond)}
	right := []CaseResult{confirmationRecord("control", "block-b", "same", 10*time.Millisecond)}
	stampPairedEvidence(left, right, 20)

	report, err := buildConfirmationReport(left, right, nil, ConfirmationOptions{
		Seed:           1,
		Confidence:     0.95,
		BootstrapCount: 50,
	})
	require.NoError(t, err)
	require.Equal(t, "block_reload_aa", report.Kind)
	require.Equal(t, "cleared_non_inferior", report.Cases[0].Disposition)
}

// TestBuildConfirmationReportAllowsIntentionalCrossArmSQLAndPlanChanges verifies that implementation changes between predecessor and candidate arms do not invalidate an otherwise controlled comparison.
func TestBuildConfirmationReportAllowsIntentionalCrossArmSQLAndPlanChanges(t *testing.T) {
	left := []CaseResult{confirmationRecord("changed", "predecessor", "binary-a", 10*time.Millisecond)}
	right := []CaseResult{confirmationRecord("changed", "candidate", "binary-b", 5*time.Millisecond)}
	left[0].SQLFingerprint = "incumbent-sql"
	right[0].SQLFingerprint = "candidate-sql"
	left[0].PostgresPlan = []string{"CTE Scan on incumbent"}
	right[0].PostgresPlan = []string{"Recursive Union"}
	stampPairedEvidence(left, right, 20)

	report, err := buildConfirmationReport(left, right, testAAReportForRecords(t, left), ConfirmationOptions{
		Seed:           1,
		Confidence:     0.95,
		BootstrapCount: 50,
		CaseNames:      []string{"changed"},
	})
	require.NoError(t, err)
	require.True(t, report.Cases[0].Comparable)
	require.True(t, report.PromotionEligible)
}

// TestConfirmationComparableRejectsFingerprintChangeWithinArm verifies that SQL drift among repetitions of one arm makes the confirmation comparison invalid.
func TestConfirmationComparableRejectsFingerprintChangeWithinArm(t *testing.T) {
	left := []CaseResult{
		confirmationRecord("changed", "predecessor", "binary-a", 10*time.Millisecond),
		confirmationRecord("changed", "predecessor", "binary-a", 10*time.Millisecond),
	}
	right := []CaseResult{confirmationRecord("changed", "candidate", "binary-b", 5*time.Millisecond)}
	left[1].SQLFingerprint = "unstable-sql"

	isComparable, reasons := confirmationComparable(left, right, performanceKey{
		dataset: left[0].Dataset,
		name:    "changed",
		backend: ModePostgresSQL,
	})
	require.False(t, isComparable)
	require.Contains(t, reasons, "SQL fingerprint changes within arm")
}

// TestConfirmationComparableIgnoresPlanningSection pins optional EXPLAIN
// planning-buffer metadata without hiding a change in execution operators.
func TestConfirmationComparableIgnoresPlanningSection(t *testing.T) {
	left := []CaseResult{
		confirmationRecord("path", "incumbent", "binary", time.Millisecond),
		confirmationRecord("path", "incumbent", "binary", time.Millisecond),
	}
	right := []CaseResult{confirmationRecord("path", "candidate", "binary", time.Millisecond)}
	left[0].PostgresPlan = []string{"Index Only Scan using edge_start_id_idx on edge"}
	left[1].PostgresPlan = []string{
		"Index Only Scan using edge_start_id_idx on edge",
		"Planning:",
		"  Buffers: shared hit=2",
		"Planning Time: 0.408 ms",
	}
	right[0].PostgresPlan = left[0].PostgresPlan
	key := performanceKey{
		dataset: left[0].Dataset,
		name:    "path",
		backend: ModePostgresSQL,
	}

	isComparable, reasons := confirmationComparable(left, right, key)
	require.True(t, isComparable, reasons)
	require.Empty(t, reasons)

	left[1].PostgresPlan[0] = "Seq Scan on edge"
	isComparable, reasons = confirmationComparable(left, right, key)
	require.False(t, isComparable)
	require.Contains(t, reasons, "intended plan shape changes within arm")
}

// TestConfirmationComparableHeapFetchTemplates checks that changing heap fetch counts
// preserves a fingerprint while changes to operators and predicates do not.
func TestConfirmationComparableHeapFetchTemplates(t *testing.T) {
	for _, mode := range []string{"heap_fetches", "missing_counter", "operator", "index_condition", "filter"} {
		t.Run(mode, func(t *testing.T) {
			left := []CaseResult{
				confirmationRecord("path", "incumbent", "binary", time.Millisecond),
				confirmationRecord("path", "incumbent", "binary", time.Millisecond),
			}
			right := []CaseResult{confirmationRecord("path", "candidate", "binary", time.Millisecond)}
			left[0].PostgresPlan = []string{
				"Nested Loop",
				"  -> Index Only Scan using edge_out_idx on edge",
				"       Index Cond: (start_id = s.id)",
				"       Heap Fetches: 0",
				"  -> Index Only Scan using edge_in_idx on edge",
				"       Filter: (id <> ALL (s.path))",
				"       Heap Fetches: 0",
			}
			left[1].PostgresPlan = append([]string(nil), left[0].PostgresPlan...)
			left[1].PostgresPlan[3] = "       Heap Fetches: 5"
			left[1].PostgresPlan[6] = "       Heap Fetches: 70"
			switch mode {
			case "missing_counter":
				left[1].PostgresPlan[3], left[1].PostgresPlan[6] = "", ""
			case "operator":
				left[1].PostgresPlan[1] = "  -> Seq Scan on edge"
			case "index_condition":
				left[1].PostgresPlan[2] = "       Index Cond: (end_id = s.id)"
			case "filter":
				left[1].PostgresPlan[5] = "       Filter: (id = ANY (s.path))"
			}
			right[0].PostgresPlan = left[0].PostgresPlan
			key := performanceKey{
				dataset: left[0].Dataset,
				name:    "path",
				backend: ModePostgresSQL,
			}
			isComparable, reasons := confirmationComparable(left, right, key)
			if mode == "heap_fetches" || mode == "missing_counter" {
				require.True(t, isComparable, reasons)
				require.Empty(t, reasons)
			} else {
				require.False(t, isComparable)
				require.Contains(t, reasons, "intended plan shape changes within arm")
			}
		})
	}
}

// TestPostgresPlanShapeIgnoresReloadedEntityIDs verifies that literal database IDs and timing noise do not alter the normalized PostgreSQL plan fingerprint.
func TestPostgresPlanShapeIgnoresReloadedEntityIDs(t *testing.T) {
	left := []string{"Index Cond: (id = '4624444'::bigint)", "Planning Time: 0.408 ms", "Execution Time: 0.224 ms"}
	right := []string{"Index Cond: (id = '4630087'::bigint)", "Planning Time: 0.189 ms", "Execution Time: 0.093 ms"}
	require.Equal(t, postgresPlanShapeSHA256(left), postgresPlanShapeSHA256(right))
}

// TestBuildConfirmationReportRejectsUnknownExactCase verifies that an exact selector must resolve to an observed case instead of yielding an empty confirmation report.
func TestBuildConfirmationReportRejectsUnknownExactCase(t *testing.T) {
	record := confirmationRecord("present", "arm", "binary", time.Millisecond)
	_, err := buildConfirmationReport([]CaseResult{record}, []CaseResult{record}, nil, ConfirmationOptions{
		Seed:           1,
		Confidence:     0.95,
		BootstrapCount: 10,
		CaseNames:      []string{"missing"},
	})
	require.ErrorContains(t, err, "unknown confirmation case")
}

// TestBuildConfirmationReportRequiresHostAAForCausalPromotion verifies a fresh binary comparison fails closed without per-case host calibration.
func TestBuildConfirmationReportRequiresHostAAForCausalPromotion(t *testing.T) {
	left := []CaseResult{confirmationRecord("changed", "predecessor", "binary-a", time.Millisecond)}
	right := []CaseResult{confirmationRecord("changed", "candidate", "binary-b", 900*time.Microsecond)}
	stampPairedEvidence(left, right, 20)

	_, err := buildConfirmationReport(left, right, nil, ConfirmationOptions{
		Confidence:     defaultConfidenceLevel,
		BootstrapCount: 10,
		CaseNames:      []string{"changed"},
	})

	require.ErrorContains(t, err, "host A/A resolution report is required")
}

// TestSameExecutableRequiresSameEffectiveTreatment verifies same executable requires same effective treatment behavior.
func TestSameExecutableRequiresSameEffectiveTreatment(t *testing.T) {
	left := []CaseResult{confirmationRecord("changed", "a1", "shared-binary", time.Millisecond)}
	right := []CaseResult{confirmationRecord("changed", "i1", "shared-binary", time.Millisecond)}
	left[0].SQLFingerprint = "a1-sql"
	right[0].SQLFingerprint = "i1-sql"
	require.False(t, sameExecutable(left, right))

	right[0].SQLFingerprint = left[0].SQLFingerprint
	right[0].Environment.Invocation = append(right[0].Environment.Invocation, "--postgres-force-shortest-executor=ASP-I1-U-DAG+MAT-M0")
	require.False(t, sameExecutable(left, right))

	right[0].Environment.Invocation = append([]string(nil), left[0].Environment.Invocation...)
	require.True(t, sameExecutable(left, right))
}

func TestConfirmationComparesSelectorValues(t *testing.T) {
	for _, test := range []struct {
		flag  string
		left  string
		right string
	}{
		{"postgres-force-shortest-executor", "SP-S3-U-D", "ASP-I1-U-DAG+MAT-M0"},
		{"postgres-force-expansion-search", "EXPANSION-SUFFIX-SEEDED-REVERSE", "EXPANSION-ENDPOINT-SEEDED-REVERSE"},
		{"postgres-force-expansion-strategy", "EXPANSION-SUFFIX-SEEDED-REVERSE", "EXPANSION-ENDPOINT-SEEDED-REVERSE"},
		{"postgres-expansion-orientation-policy", "orientation-probe-v1", "orientation-probe-v2"},
		{"postgres-reference-arms", "round_trip", "suffix_seeded_reverse_ordered_ids"},
	} {
		t.Run(test.flag, func(t *testing.T) {
			left := []CaseResult{confirmationRecord("path", "incumbent", "shared-binary", time.Millisecond)}
			right := []CaseResult{confirmationRecord("path", "candidate", "shared-binary", time.Millisecond)}
			left[0].Environment.Invocation = []string{"graphbench", "-" + test.flag, test.left}
			right[0].Environment.Invocation = []string{"graphbench", "-" + test.flag, test.right}
			stampPairedEvidence(left, right, 20)
			options := ConfirmationOptions{
				Confidence:     defaultConfidenceLevel,
				BootstrapCount: 10,
				CaseNames:      []string{"path"},
			}

			_, err := buildConfirmationReport(left, right, nil, options)
			require.ErrorContains(t, err, "host A/A resolution report is required")

			right[0].Environment.Invocation = []string{"graphbench", "--" + test.flag + "=" + test.left}
			report, err := buildConfirmationReport(left, right, nil, options)
			require.NoError(t, err)
			require.Equal(t, "block_reload_aa", report.Kind)
		})
	}
}

func TestTreatmentOptionsBooleanFlags(t *testing.T) {
	environment := &RunEnvironment{
		Invocation: []string{"graphbench", "-" + flagPostgresRuntimePool, "-postgres-expansion-orientation-policy", "orientation-probe-v2"},
	}
	require.Equal(t, []string{"option=-postgres-expansion-orientation-policy=orientation-probe-v2", "option=-" + flagPostgresRuntimePool}, treatmentOptions(environment))

	environment.Invocation = append(environment.Invocation, "--"+flagPostgresRuntimePool+"=false")
	require.Equal(t, []string{"option=-postgres-expansion-orientation-policy=orientation-probe-v2"}, treatmentOptions(environment))
}

// TestConfirmationRejectsMixedTreatmentRounds checks every round's invocation
// even when the binary and emitted SQL match the all-raw treatment.
func TestConfirmationRejectsMixedTreatmentRounds(t *testing.T) {
	left := []CaseResult{
		confirmationRecord("path", "incumbent", "shared-binary", time.Millisecond),
		confirmationRecord("path", "incumbent", "shared-binary", time.Millisecond),
	}
	right := []CaseResult{
		confirmationRecord("path", "candidate", "shared-binary", time.Millisecond),
		confirmationRecord("path", "candidate", "shared-binary", time.Millisecond),
	}
	require.True(t, sameExecutable(left, right))

	right[1].Environment.Invocation = []string{"-" + flagPostgresRuntimePool}
	require.False(t, sameExecutable(left, right))
	_, err := buildConfirmationReport(left, right, nil, ConfirmationOptions{Confidence: defaultConfidenceLevel})
	require.ErrorContains(t, err, "right artifact has inconsistent treatment options")
}

// TestBuildConfirmationReportSeparatesRuntimePoolTreatments ensures shared SQL
// and binary fingerprints cannot exempt cache comparisons from causal evidence.
func TestBuildConfirmationReportSeparatesRuntimePoolTreatments(t *testing.T) {
	for _, test := range []struct {
		// name identifies the runtime-configuration flag pair under test.
		name string

		// left is the invocation flag applied to the incumbent arm; empty means none.
		left string

		// right is the invocation flag applied to the candidate arm; empty means none.
		right string
	}{
		{
			name:  "cache versus runtime",
			left:  "-postgres-runtime-pool",
			right: "-postgres-topology-cache",
		},
		{
			name:  "cache versus raw",
			right: "-postgres-topology-cache",
		},
		{
			name:  "runtime versus raw",
			right: "-postgres-runtime-pool",
		},
		{
			name:  "cache equals syntax",
			right: "--postgres-topology-cache=true",
		},
		{
			name:  "runtime equals syntax",
			right: "--postgres-runtime-pool=true",
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			left := []CaseResult{confirmationRecord("path", "incumbent", "shared-binary", time.Millisecond)}
			right := []CaseResult{confirmationRecord("path", "candidate", "shared-binary", time.Millisecond)}
			left[0].Environment.Invocation = []string{test.left}
			right[0].Environment.Invocation = []string{test.right}
			stampPairedEvidence(left, right, 20)
			options := ConfirmationOptions{
				Seed:           1,
				Confidence:     defaultConfidenceLevel,
				BootstrapCount: 10,
				CaseNames:      []string{"path"},
			}

			_, err := buildConfirmationReport(left, right, nil, options)
			require.ErrorContains(t, err, "host A/A resolution report is required")
			report, err := buildConfirmationReport(left, right, testAAReportForRecords(t, left), options)
			require.NoError(t, err)
			require.Equal(t, "causal_confirmation", report.Kind)
			require.True(t, report.Cases[0].TimingGated)
			require.Equal(t, "cleared_non_inferior", report.Cases[0].Disposition)

			// Identical runtime configuration remains a genuine A/A control.
			right[0].Environment.Invocation = append([]string(nil), left[0].Environment.Invocation...)
			report, err = buildConfirmationReport(left, right, nil, options)
			require.NoError(t, err)
			require.Equal(t, "block_reload_aa", report.Kind)
		})
	}
}

// TestCreateConfirmationReportReadsLegacyCapture verifies old cache records
// retain their treatment and byte provenance in a new confirmation report.
func TestCreateConfirmationReportReadsLegacyCapture(t *testing.T) {
	const caseName = "path"
	var (
		directory  = t.TempDir()
		leftPath   = filepath.Join(directory, "runtime-pool.jsonl")
		rightPath  = filepath.Join(directory, "legacy-cache.jsonl")
		aaPath     = filepath.Join(directory, "aa.json")
		reportPath = filepath.Join(directory, "report", "confirmation.json")
		left       = []CaseResult{confirmationRecord(caseName, "incumbent", "shared-binary", time.Millisecond)}
		right      = []CaseResult{confirmationRecord(caseName, "legacy", "shared-binary", time.Millisecond)}
		options    = ConfirmationOptions{
			Seed:           1,
			Confidence:     defaultConfidenceLevel,
			BootstrapCount: 10,
			CaseNames:      []string{caseName},
		}
	)
	left[0].Environment.Invocation = []string{"-" + flagPostgresRuntimePool}
	right[0].Environment.Invocation = []string{"-" + legacyTopologyCacheFlag}
	stampPairedEvidence(left, right, 20)
	require.NoError(t, writeJSONLFile(leftPath, left))
	// legacyCapture combines a current benchmark record with the historical cache evidence.
	type legacyCapture struct {
		// CaseResult carries the benchmark fields shared with current captures.
		CaseResult

		// TopologyCache holds the historical evidence that the report reads as opaque data.
		TopologyCache json.RawMessage `json:"topology_cache"`
	}

	legacy, err := json.Marshal(legacyCapture{
		CaseResult:    right[0],
		TopologyCache: json.RawMessage(`{"expected_serving":true,"served_delta":73}`),
	})
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(rightPath, append(legacy, '\n'), 0o600))

	err = createConfirmationReport(leftPath, rightPath, "", reportPath, options)
	require.ErrorContains(t, err, "host A/A resolution report is required")
	require.NoFileExists(t, reportPath)

	require.NoError(t, writeAAResolutionReport(aaPath, *testAAReportForRecords(t, left)))
	require.NoError(t, createConfirmationReport(leftPath, rightPath, aaPath, reportPath, options))

	content, err := os.ReadFile(reportPath)
	require.NoError(t, err)
	var report ConfirmationReport
	require.NoError(t, json.Unmarshal(content, &report))
	require.Equal(t, "causal_confirmation", report.Kind)
	require.Len(t, report.Cases, 1)
	require.Equal(t, "cleared_non_inferior", report.Cases[0].Disposition)
	for path, digest := range map[string]string{
		leftPath: report.LeftSHA256, rightPath: report.RightSHA256, aaPath: report.AAReportSHA256,
	} {
		expected, err := fileSHA256(path)
		require.NoError(t, err)
		require.Equal(t, expected, digest, path)
	}
}

// TestBuildConfirmationReportKeepsStressTimingDiagnostic verifies stress comparisons remain descriptive and need no promotion calibration.
func TestBuildConfirmationReportKeepsStressTimingDiagnostic(t *testing.T) {
	left := []CaseResult{confirmationRecord("stress", "predecessor", "binary-a", time.Millisecond)}
	right := []CaseResult{confirmationRecord("stress", "candidate", "binary-b", 10*time.Millisecond)}
	left[0].Shape.FixtureTier = "stress"
	right[0].Shape.FixtureTier = "stress"

	report, err := buildConfirmationReport(left, right, nil, ConfirmationOptions{
		Confidence:     defaultConfidenceLevel,
		BootstrapCount: 10,
		CaseNames:      []string{"stress"},
	})

	require.NoError(t, err)
	require.False(t, report.PromotionEligible)
	require.False(t, report.Cases[0].TimingGated)
	require.Equal(t, "stress_diagnostic", report.Cases[0].Disposition)
}

// TestBuildConfirmationReportKeepsDiagnosticSplitOutOfPromotion verifies a
// normal-tier boundary case remains evaluation-only by declaration.
func TestBuildConfirmationReportKeepsDiagnosticSplitOutOfPromotion(t *testing.T) {
	left := []CaseResult{confirmationRecord("boundary", "predecessor", "binary-a", time.Millisecond)}
	right := []CaseResult{confirmationRecord("boundary", "candidate", "binary-b", 10*time.Millisecond)}
	left[0].Shape.QualificationSplit = "diagnostic"
	right[0].Shape.QualificationSplit = "diagnostic"

	report, err := buildConfirmationReport(left, right, nil, ConfirmationOptions{
		Confidence:     defaultConfidenceLevel,
		BootstrapCount: 10,
		CaseNames:      []string{"boundary"},
	})

	require.NoError(t, err)
	require.False(t, report.PromotionEligible)
	require.False(t, report.Cases[0].TimingGated)
	require.Equal(t, "qualification_diagnostic", report.Cases[0].Disposition)
}

// TestBuildConfirmationReportRequiresIndependentTraversalHoldout verifies a
// clean training result cannot qualify a traversal candidate without an
// independently named frozen-holdout case.
func TestBuildConfirmationReportRequiresIndependentTraversalHoldout(t *testing.T) {
	left := []CaseResult{
		confirmationRecord("sp-training", "predecessor", "binary-a", 10*time.Millisecond),
		confirmationRecord("sp-holdout", "predecessor", "binary-a", 10*time.Millisecond),
	}
	right := []CaseResult{
		confirmationRecord("sp-training", "candidate", "binary-b", 5*time.Millisecond),
		confirmationRecord("sp-holdout", "candidate", "binary-b", 5*time.Millisecond),
	}
	for _, records := range [][]CaseResult{left, right} {
		records[0].Category = "generated_shortest_path_v2"
		records[0].Shape.QualificationSplit = "training"
		records[1].Category = "generated_shortest_path_v2"
		records[1].Shape.QualificationSplit = "holdout"
	}
	stampPairedEvidence(left, right, 20)

	report, err := buildConfirmationReport(left, right, testAAReportForRecords(t, left), ConfirmationOptions{
		Seed:           1,
		Confidence:     defaultConfidenceLevel,
		BootstrapCount: 50,
		CaseNames:      []string{"sp-training", "sp-holdout"},
	})
	require.NoError(t, err)
	require.True(t, report.QualificationRequired)
	require.True(t, report.TrainingPassed)
	require.True(t, report.HoldoutPassed)
	require.True(t, report.QualificationPassed)
	require.True(t, report.PromotionEligible)

	left = left[:1]
	right = right[:1]
	report, err = buildConfirmationReport(left, right, testAAReportForRecords(t, left), ConfirmationOptions{
		Seed:           1,
		Confidence:     defaultConfidenceLevel,
		BootstrapCount: 50,
		CaseNames:      []string{"sp-training"},
	})
	require.NoError(t, err)
	require.True(t, report.TrainingPassed)
	require.False(t, report.HoldoutPassed)
	require.False(t, report.QualificationPassed)
	require.False(t, report.PromotionEligible)
}

// confirmationRecord returns a stable PostgreSQL observation annotated with the requested arm and binary identity.
func confirmationRecord(name, arm, binary string, duration time.Duration) CaseResult {
	record := perfGateRecord(name, ModePostgresSQL, duration, 10, 50)
	record.SQLFingerprint = "sql"
	record.ObservedRows = []string{"[1]"}
	record.Fixture = &FixtureMetadata{Checksum: "fixture"}
	record.Environment = &RunEnvironment{
		Arm:          arm,
		BinarySHA256: binary,
		GOOS:         "linux",
		GOARCH:       "amd64",
		CPUCount:     8,
		CPUModel:     "test-cpu",
		Kernel:       "test-kernel",
		CgroupCPU:    "max 100000",
	}
	return record
}
