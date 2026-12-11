// Copyright 2026 Specter Ops, Inc.
// SPDX-License-Identifier: Apache-2.0

//go:build manual_integration

package main

import (
	"context"
	"net/url"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// TestRuntimePoolBenchmarkSemantics preserves the scale cohort across the
// PostgreSQL production pool and Neo4j, including exact fixture observations
// for shortest paths and duplicate expansion results.
func TestRuntimePoolBenchmarkSemantics(t *testing.T) {
	const (
		datasetDir = "../../integration/testdata"
		poolSize   = 1
		warmups    = 1
		iterations = 2
	)

	connection := os.Getenv("CONNECTION_STRING")
	if connection == "" {
		t.Skip("CONNECTION_STRING env var is not set")
	}
	connectionURL, err := url.Parse(connection)
	require.NoError(t, err)
	corpus, err := loadScaleCorpus("../../benchmark/testdata/scale")
	require.NoError(t, err)
	caseNames := []string{
		"shortest_distance_bound_pair",
		"one_shortest_path_bound_pair",
		"GSP-D00-F001_path_zero",
		"GSP-D02-F016_distance",
		"GSP-D02-F016_path",
		"GSP-D04-F128_disconnected",
		"GSP-D04-F128_all_shortest_diamond",
		"GSPV2-TRAINING-inbound-early-depth1-all-shortest-max16",
		"EXPAND-INTO-01-typed-singleton-pair",
		"EXPAND-INTO-05-self-loop",
		"EXPAND-INTO-11-directionless-self-loop",
	}
	for _, testCase := range corpus.Cases {
		switch testCase.Category {
		case "generated_fixed_suffix_expansion", "fixed_suffix_expansion", "generated_endpoint_seeded_expansion":
			caseNames = append(caseNames, testCase.Name)
		}
	}
	selected, _, err := selectScaleCorpus(corpus, CorpusSelectors{
		Cases: caseNames,
	})
	require.NoError(t, err)
	require.Len(t, selected.Cases, 81)

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Minute)
	defer cancel()

	switch connectionURL.Scheme {
	case "postgres", "postgresql":
		runner, err := newPostgresSQLRunnerWithExistingGraph(ctx, datasetDir, connection, selected, poolSize, 1, nil, false, nil, "", "", true, nil)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, runner.Close(context.Background())) })
		require.EqualValues(t, poolSize, runner.pool.Config().MinConns)
		require.EqualValues(t, poolSize, runner.pool.Config().MaxConns)

		records, err := runner.Run(ctx, warmups, iterations, selected)
		require.NoError(t, err)
		require.Len(t, records, len(selected.Cases))
		for _, record := range records {
			require.Equal(t, StatusOK, record.Status, "%s: %s", record.Name, record.Error)
			require.NotNil(t, record.ParseCache, record.Name)
			require.Len(t, record.Stats.Samples, iterations+1, record.Name)
			require.Equal(t, "cold", record.Stats.Samples[0].Classification, record.Name)
			if record.Name == "GSP-D04-F128_all_shortest_diamond" {
				require.Contains(t, record.SQL, "all_shortest_paths_dag_v2")
				require.NotNil(t, record.PostgresEnvironment)
				require.Equal(t, "repeatable read", record.PostgresEnvironment.TransactionIsolation)
			}
		}
	case "neo4j", "neo4j+s", "neo4j+ssc":
		expected := 0
		for _, testCase := range selected.Cases {
			if testCase.Supports(ModeNeo4j) {
				expected++
			} else {
				reason, declared := testCase.UnsupportedReason(ModeNeo4j)
				require.True(t, declared, testCase.Name)
				require.NotEmpty(t, reason, testCase.Name)
			}
		}
		require.Equal(t, 69, expected, "the other twelve cases are existing PostgreSQL diagnostic declarations")
		runner, err := newNeo4jRunner(ctx, datasetDir, connection, selected)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, runner.Close(context.Background())) })
		records, err := runner.Run(ctx, warmups, iterations, selected)
		require.NoError(t, err)
		require.Equal(t, expected, len(records))
		for _, record := range records {
			require.Equal(t, StatusOK, record.Status, "%s: %s", record.Name, record.Error)
		}
	default:
		t.Skip("CONNECTION_STRING does not select PostgreSQL or Neo4j")
	}
}
