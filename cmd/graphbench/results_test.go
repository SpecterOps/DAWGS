// Copyright 2026 Specter Ops, Inc.
//
// Licensed under the Apache License, Version 2.0
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
//
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// TestAppendJSONLFileValidatesRunIdentityAndDuplicateRounds verifies append-only accumulation across rounds while rejecting duplicate keys and changes to arm or run UUID.
func TestAppendJSONLFileValidatesRunIdentityAndDuplicateRounds(t *testing.T) {
	path := filepath.Join(t.TempDir(), "rounds.jsonl")
	record := func(round int, arm, runUUID, binary string) CaseResult {
		return CaseResult{
			Dataset:       "fixture",
			Name:          "case",
			ExecutionMode: ModePostgresSQL,
			Status:        StatusOK,
			Environment: &RunEnvironment{
				Round:           round,
				Arm:             arm,
				RunUUID:         runUUID,
				BinarySHA256:    binary,
				DirtyDiffSHA256: "diff",
			},
		}
	}

	require.NoError(t, appendJSONLFile(path, []CaseResult{record(1, "candidate", "run-1", "binary")}))
	require.NoError(t, appendJSONLFile(path, []CaseResult{record(2, "candidate", "run-1", "binary")}))
	records, err := readJSONLFile(path)
	require.NoError(t, err)
	require.Len(t, records, 2)

	require.ErrorContains(t, appendJSONLFile(path, []CaseResult{record(2, "candidate", "run-1", "binary")}), "duplicate record")
	require.ErrorContains(t, appendJSONLFile(path, []CaseResult{record(3, "incumbent", "run-1", "binary")}), "run identity mismatch")
	require.ErrorContains(t, appendJSONLFile(path, []CaseResult{record(3, "candidate", "run-2", "binary")}), "run identity mismatch")

	runtimePool := record(4, "candidate", "run-1", "binary")
	runtimePool.Environment.Invocation = []string{"-" + flagPostgresRuntimePool}
	mixed := []CaseResult{record(3, "candidate", "run-1", "binary"), runtimePool}
	require.ErrorContains(t, appendJSONLFile(path, mixed), "treatment options mismatch")
	require.ErrorContains(t, appendJSONLFile(path, []CaseResult{runtimePool}), "treatment options mismatch")
	records, err = readJSONLFile(path)
	require.NoError(t, err)
	require.Len(t, records, 2, "a rejected append leaves the artifact intact")

	withSelector := record(1, "candidate", "run-2", "binary")
	withSelector.Environment.Invocation = []string{"-postgres-force-shortest-executor", "SP-S3-U-D"}
	appended := record(2, "candidate", "run-2", "binary")
	appended.Environment.Invocation = []string{"-postgres-force-shortest-executor", "ASP-I1-U-DAG+MAT-M0"}
	require.ErrorContains(t, validateJSONLAppend([]CaseResult{withSelector}, []CaseResult{appended}), "treatment options mismatch")
	appended.Environment.Invocation = []string{"--postgres-force-shortest-executor=SP-S3-U-D"}
	require.NoError(t, validateJSONLAppend([]CaseResult{withSelector}, []CaseResult{appended}))
}

// TestComputeDurationStatsRejectsEmptyDurations verifies that aggregate statistics cannot be fabricated without at least one timing observation.
func TestComputeDurationStatsRejectsEmptyDurations(t *testing.T) {
	_, err := computeDurationStats(nil)

	require.ErrorContains(t, err, "at least one duration")
}

// TestComputeDurationStatsCopiesAndSortsDurations verifies aggregate values, preservation of input/sample order, default warm labels, backend metadata, and round relabeling.
func TestComputeDurationStatsCopiesAndSortsDurations(t *testing.T) {
	durations := []time.Duration{
		30 * time.Millisecond,
		10 * time.Millisecond,
		20 * time.Millisecond,
	}

	stats, err := computeDurationStats(durations)

	require.NoError(t, err)
	require.Equal(t, 3, stats.Iterations)
	require.Equal(t, 20*time.Millisecond, stats.Median)
	require.Equal(t, 30*time.Millisecond, stats.P95)
	require.Equal(t, 30*time.Millisecond, stats.P99)
	require.False(t, stats.P99Gated)
	require.Equal(t, 30*time.Millisecond, stats.Max)
	require.Equal(t, 30*time.Millisecond, durations[0])
	require.Equal(t, 10*time.Millisecond, durations[1])
	require.Equal(t, 20*time.Millisecond, durations[2])
	require.Equal(t, []LatencySample{
		{
			Round:          1,
			Iteration:      1,
			Classification: "warm",
			Duration:       30 * time.Millisecond,
		},
		{
			Round:          1,
			Iteration:      2,
			Classification: "warm",
			Duration:       10 * time.Millisecond,
		},
		{
			Round:          1,
			Iteration:      3,
			Classification: "warm",
			Duration:       20 * time.Millisecond,
		},
	}, stats.Samples)

	labelLatencySamples(&stats, ModePostgresSQL, ScaleCase{
		Name:    "case",
		Dataset: "fixture",
	})
	require.Equal(t, ModePostgresSQL, stats.Samples[0].Backend)
	require.Equal(t, "case", stats.Samples[0].Case)
	require.Equal(t, "fixture", stats.Samples[0].Dataset)

	setSampleRound(&stats, 7)
	require.Equal(t, 7, stats.Samples[0].Round)
	require.Equal(t, 7, stats.Samples[2].Round)
}

// TestComputeDurationStatsUsesNearestRankP95 verifies that twenty ordered samples select the nineteenth value for P95 while retaining the twentieth as maximum.
func TestComputeDurationStatsUsesNearestRankP95(t *testing.T) {
	durations := make([]time.Duration, 20)
	for idx := range durations {
		durations[idx] = time.Duration(idx+1) * time.Millisecond
	}

	stats, err := computeDurationStats(durations)

	require.NoError(t, err)
	require.Equal(t, 19*time.Millisecond, stats.P95)
	require.Equal(t, 20*time.Millisecond, stats.Max)
}

// TestCheckStateExpectationChecksRowsAndScalar verifies simultaneous row/scalar acceptance and a scalar-specific diagnostic on mismatch.
func TestCheckStateExpectationChecksRowsAndScalar(t *testing.T) {
	rowCount := int64(1)
	scalar := int64(3)

	require.NoError(t, checkStateExpectation(
		StateQueryResult{
			RowCount:  1,
			ScalarInt: &scalar,
		},
		ExpectedResult{
			RowCount:  &rowCount,
			ScalarInt: &scalar,
		},
	))

	wrong := int64(4)
	require.ErrorContains(t, checkStateExpectation(
		StateQueryResult{
			RowCount:  1,
			ScalarInt: &scalar,
		},
		ExpectedResult{ScalarInt: &wrong},
	), "expected scalar integer 4")
}

// TestValidateBackendObservationsPreservesDuplicateStableRows verifies multiset semantics: equal duplicate rows match across backends, but dropping one duplicate does not.
func TestValidateBackendObservationsPreservesDuplicateStableRows(t *testing.T) {
	records := []CaseResult{
		{
			Dataset:           "fixture",
			Name:              "case",
			ExecutionMode:     ModePostgresSQL,
			Status:            StatusOK,
			StableObservation: true,
			ObservedRows:      []string{`["a"]`, `["a"]`},
		},
		{
			Dataset:           "fixture",
			Name:              "case",
			ExecutionMode:     ModeNeo4j,
			Status:            StatusOK,
			StableObservation: true,
			ObservedRows:      []string{`["a"]`, `["a"]`},
		},
	}
	require.NoError(t, validateBackendObservations(records))

	records[1].ObservedRows = []string{`["a"]`}
	require.ErrorContains(t, validateBackendObservations(records), "backend observations differ")
}

// TestNewCaseResultCrossChecksExactPathSets verifies that path observations
// become stable cross-backend evidence only when an exact nonempty path set or
// an exact empty result is declared.
func TestNewCaseResultCrossChecksExactPathSets(t *testing.T) {
	record := newCaseResult(ScaleCase{
		Expected: ExpectedResult{
			ResultKind: "path_set",
		},
	}, ModePostgresSQL, nil)
	require.False(t, record.StableObservation)

	record = newCaseResult(ScaleCase{
		Expected: ExpectedResult{
			ResultKind: "path_set",
			PathRows: []ExpectedPath{{
				Nodes: []string{"start"},
			}},
		},
	}, ModePostgresSQL, nil)
	require.True(t, record.StableObservation)

	zero := int64(0)
	record = newCaseResult(ScaleCase{
		Expected: ExpectedResult{
			ResultKind: "path_set",
			RowCount:   &zero,
		},
	}, ModePostgresSQL, nil)
	require.True(t, record.StableObservation)
}
