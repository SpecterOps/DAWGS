// Copyright 2026 Specter Ops, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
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
	"context"
	"errors"
	"strconv"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/specterops/dawgs/drivers/pg"
	"github.com/specterops/dawgs/graph"
	"github.com/specterops/dawgs/opengraph"
	"github.com/stretchr/testify/require"
)

// TestStableRowValuesReverseMapsNodeIDs verifies that scalar and node IDs become fixture keys while node-kind metadata is preserved.
func TestStableRowValuesReverseMapsNodeIDs(t *testing.T) {
	values, err := stableRowValues(
		[]any{int64(101), graph.NewNode(102, nil, graph.StringKind("Group"))},
		graph.NewValueMapper(),
		reverseIDMap(opengraph.IDMap{"start": 101, "end": 102}),
		true,
		false,
	)
	require.NoError(t, err)
	require.Equal(t, "start", values[0])
	require.Equal(t, stableNodeObservation{
		Identity: "end",
		Kinds:    []string{"Group"},
	}, values[1])
}

// TestResultContainsNodeIDs verifies that only ID-set and ID-row expectations request physical-to-logical ID normalization.
func TestResultContainsNodeIDs(t *testing.T) {
	require.True(t, resultContainsNodeIDs(ExpectedResult{ResultKind: "id_set"}))
	require.True(t, resultContainsNodeIDs(ExpectedResult{ResultKind: "id_rows"}))
	require.False(t, resultContainsNodeIDs(ExpectedResult{ResultKind: "scalar"}))
	require.False(t, resultContainsNodeIDs(ExpectedResult{ResultKind: "path_set"}))
}

// TestStableRowValuesMapsNativePathValues verifies that driver-native paths normalize into logical node identities and directed relationship observations.
func TestStableRowValuesMapsNativePathValues(t *testing.T) {
	start := graph.NewNode(1, nil, graph.StringKind("Start"))
	end := graph.NewNode(2, nil, graph.StringKind("End"))
	edge := graph.NewRelationship(3, 1, 2, nil, graph.StringKind("Edge"))
	mapper := graph.NewValueMapper(func(value, target any) bool {
		path, sourceOK := value.(string)
		mapped, targetOK := target.(*graph.Path)
		if sourceOK && targetOK && path == "native-path" {
			*mapped = graph.Path{
				Nodes: []*graph.Node{start, end},
				Edges: []*graph.Relationship{edge},
			}
			return true
		}
		return false
	})

	values, err := stableRowValues(
		[]any{"native-path"},
		mapper,
		reverseIDMap(opengraph.IDMap{"start": 1, "end": 2}),
		false,
		true,
	)

	require.NoError(t, err)
	require.Equal(t, stablePathObservation{
		Nodes: []stableNodeObservation{
			{
				Identity: "start",
				Kinds:    []string{"Start"},
			},
			{
				Identity: "end",
				Kinds:    []string{"End"},
			},
		},
		Relationships: []stableRelationshipObservation{{
			Start: "start",
			End:   "end",
			Kind:  "Edge",
		}},
	}, values[0])
}

// TestStablePathReconstructsRepeatedCycleAndSelfLoopNodes verifies a backend
// path that supplies distinct nodes still produces the complete ordered Cypher
// walk, including repeated occurrences at cycles and self-loops.
func TestStablePathReconstructsRepeatedCycleAndSelfLoopNodes(t *testing.T) {
	root := graph.NewNode(1, nil)
	cycle := graph.NewNode(2, nil)
	terminal := graph.NewNode(3, nil)
	path := graph.Path{
		Nodes: []*graph.Node{root, cycle, terminal},
		Edges: []*graph.Relationship{
			graph.NewRelationship(10, 1, 2, nil, graph.StringKind("Expand")),
			graph.NewRelationship(11, 2, 1, nil, graph.StringKind("Expand")),
			graph.NewRelationship(12, 1, 1, nil, graph.StringKind("Expand")),
			graph.NewRelationship(13, 1, 3, nil, graph.StringKind("Complete")),
		},
	}

	observed, err := stablePath(path, reverseIDMap(opengraph.IDMap{
		"root": 1, "cycle": 2, "terminal": 3,
	}))

	require.NoError(t, err)
	require.Equal(t, []string{"root", "cycle", "root", "root", "terminal"}, []string{
		observed.Nodes[0].Identity,
		observed.Nodes[1].Identity,
		observed.Nodes[2].Identity,
		observed.Nodes[3].Identity,
		observed.Nodes[4].Identity,
	})
}

// TestStablePathReconstructsInboundTraversal verifies relationship storage
// direction does not reverse the public path walk.
func TestStablePathReconstructsInboundTraversal(t *testing.T) {
	root := graph.NewNode(1, nil)
	terminal := graph.NewNode(2, nil)
	observed, err := stablePath(graph.Path{
		Nodes: []*graph.Node{root, terminal},
		Edges: []*graph.Relationship{
			graph.NewRelationship(10, 2, 1, nil, graph.StringKind("Expand")),
		},
	}, reverseIDMap(opengraph.IDMap{"root": 1, "terminal": 2}))

	require.NoError(t, err)
	require.Equal(t, "root", observed.Nodes[0].Identity)
	require.Equal(t, "terminal", observed.Nodes[1].Identity)
}

// TestStablePathRejectsNoncontiguousRelationships verifies malformed backend
// path values cannot manufacture a stable observation.
func TestStablePathRejectsNoncontiguousRelationships(t *testing.T) {
	_, err := stablePath(graph.Path{
		Nodes: []*graph.Node{graph.NewNode(1, nil), graph.NewNode(2, nil), graph.NewNode(3, nil)},
		Edges: []*graph.Relationship{
			graph.NewRelationship(10, 2, 3, nil, graph.StringKind("Expand")),
		},
	}, nil)

	require.ErrorContains(t, err, "is not contiguous")
}

// TestStableRowValuesRejectsRelationshipReuseWithinPath verifies that observation normalization rejects a trail containing the same physical relationship twice.
func TestStableRowValuesRejectsRelationshipReuseWithinPath(t *testing.T) {
	start := graph.NewNode(1, nil)
	end := graph.NewNode(2, nil)
	relationship := graph.NewRelationship(10, 1, 2, nil, graph.StringKind("Edge"))
	_, err := stableRowValues([]any{graph.Path{
		Nodes: []*graph.Node{start, end, start},
		Edges: []*graph.Relationship{relationship, relationship},
	}}, graph.NewValueMapper(), reverseIDMap(opengraph.IDMap{"start": 1, "end": 2}), false, true)
	require.ErrorContains(t, err, "reuses relationship ID 10")
}

// TestStableRelationshipUsesLogicalFixtureKeyAsCrossBackendIdentity verifies that a relationship's logical_key property, rather than its backend ID, identifies it across engines.
func TestStableRelationshipUsesLogicalFixtureKeyAsCrossBackendIdentity(t *testing.T) {
	properties := graph.NewProperties().Set("logical_key", "branch-0001-level-02")
	relationship := graph.NewRelationship(99, 1, 2, properties, graph.StringKind("MemberOf"))

	stable := stableRelationship(relationship, map[graph.ID]string{1: "start", 2: "end"})
	require.Equal(t, "branch-0001-level-02", stable.Identity)
	require.Equal(t, "start", stable.Start)
	require.Equal(t, "end", stable.End)
}

// TestObserveCypherReturnsZeroValueOnResultError verifies that an iterator failure cannot leak a partially populated state observation.
func TestObserveCypherReturnsZeroValueOnResultError(t *testing.T) {
	tx := &scaleWriteTestTransaction{
		database: &scaleWriteTestDatabase{},
	}

	observation, err := observeCypher(tx, "unexpected", nil)

	require.ErrorContains(t, err, "unexpected query")
	require.Equal(t, StateQueryResult{}, observation)
}

// TestPostgresRuntimeReadMeasurements retains Cypher execution, the complete
// ID bag, sample boundaries, and SQL plan evidence with the cache arm removed.
func TestPostgresRuntimeReadMeasurements(t *testing.T) {
	const (
		cypher     = "MATCH (n) RETURN id(n)"
		warmups    = 1
		iterations = 2
	)
	var (
		rows     = [][]any{{int64(2)}, {int64(1)}, {int64(1)}}
		ids      = opengraph.IDMap{"first": 1, "second": 2}
		expected = ExpectedResult{
			ResultKind: "id_rows",
			RowCount:   int64Pointer(3),
			IDRows:     [][]string{{"first"}, {"second"}, {"first"}},
		}
	)
	for _, scenario := range []struct {
		// name identifies the measurement or observation boundary covered.
		name string
		// readIsolation controls transaction options for timing and plan replay.
		readIsolation pgx.TxIsoLevel
		// postflight overrides the last observation to simulate data drift.
		postflight [][]any
		// explainError injects a plan failure after all timing transactions.
		explainError error
		// wantError is the reported error for an invalid measurement.
		wantError string
	}{
		{
			name: "default SQL",
		},
		{
			name:          "stable snapshot",
			readIsolation: pgx.RepeatableRead,
		},
		{
			name:       "changed cardinality",
			postflight: rows[:2],
			wantError:  "postflight row count changed",
		},
		{
			name:       "changed duplicate bag",
			postflight: [][]any{{int64(2)}, {int64(2)}, {int64(1)}},
			wantError:  "postflight result changed",
		},
		{
			name:         "plan failure",
			explainError: errors.New("plan unavailable"),
			wantError:    "plan unavailable",
		},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			var cypherCalls, planCalls int
			database := &runtimeReadTestDatabase{
				checkOptions: func(config pg.Config) {
					require.Equal(t, scenario.readIsolation, config.Options.IsoLevel)
				},
				dispatch: func(raw bool, statement string) graph.Result {
					if raw {
						require.True(t, strings.HasPrefix(statement, "EXPLAIN "), "plan reads must use SQL")
						planCalls++
						if scenario.explainError != nil {
							return graph.NewErrorResult(scenario.explainError)
						}
						return (&referenceTransactionOptionTestTransaction{}).Raw(statement, nil)
					}

					require.Equal(t, cypher, statement)
					cypherCalls++
					if cypherCalls == 1+warmups+1+iterations+1 && scenario.postflight != nil {
						return &scaleWriteTestResult{
							rows: scenario.postflight,
						}
					}
					return &scaleWriteTestResult{
						rows: rows,
					}
				},
			}
			driver := pg.NewDriver(0, nil)
			t.Cleanup(driver.SchemaManager.Close)
			runner := &postgresSQLRunner{
				db:             database,
				pgDriver:       driver,
				poolSize:       2,
				repeatableRead: scenario.readIsolation == pgx.RepeatableRead,
			}
			record := runner.runCase(t.Context(), warmups, iterations, ScaleCase{
				Name:     "native-read",
				Cypher:   cypher,
				Expected: expected,
			}, ids)

			require.Equal(t, 1+warmups+1+iterations+1, cypherCalls, "cold, warmup, preflight, samples, and postflight")
			require.NotNil(t, record.ParseCache)
			if scenario.wantError != "" {
				require.Equal(t, StatusError, record.Status)
				require.Contains(t, record.Error, scenario.wantError)
				require.Empty(t, record.SQLFingerprint)
				return
			}

			require.Equal(t, StatusOK, record.Status, record.Error)
			require.Equal(t, 2, planCalls)
			require.Equal(t, []string{`["first"]`, `["first"]`, `["second"]`}, record.ObservedRows)
			require.EqualValues(t, 3, record.RowCount)
			require.Equal(t, warmups, record.Stats.WarmupIterations)
			require.Equal(t, iterations, record.Stats.Iterations)
			require.Len(t, record.Stats.Samples, iterations+1)
			require.Equal(t, "cold", record.Stats.Samples[0].Classification)
			require.NotEmpty(t, record.SQLFingerprint)
			require.NotEmpty(t, record.PostgresPlanJSON)
		})
	}
}

// runtimeReadTestDatabase exposes only the production runner's read surface.
type runtimeReadTestDatabase struct {
	// Database supplies the unused graph database methods.
	graph.Database

	// checkOptions verifies the options applied to each timed or plan read.
	checkOptions func(pg.Config)
	// dispatch supplies Cypher measurement rows or raw SQL plan rows.
	dispatch func(raw bool, statement string) graph.Result
}

// ReadTransaction applies the actual driver options before running the read delegate.
func (s *runtimeReadTestDatabase) ReadTransaction(_ context.Context, delegate graph.TransactionDelegate, options ...graph.TransactionOption) error {
	var (
		config   pg.Config
		settings = graph.TransactionConfig{
			DriverConfig: &config,
		}
	)
	for _, option := range options {
		option(&settings)
	}
	s.checkOptions(config)
	return delegate(&runtimeReadTestTransaction{
		dispatch: s.dispatch,
	})
}

// runtimeReadTestTransaction distinguishes Cypher and raw SQL dispatch.
type runtimeReadTestTransaction struct {
	// Transaction supplies the unused graph transaction methods.
	graph.Transaction

	// dispatch records the actual graph transaction entry point.
	dispatch func(raw bool, statement string) graph.Result
}

// Query supplies the rows measured through the normal graph driver.
func (s *runtimeReadTestTransaction) Query(source string, _ map[string]any) graph.Result {
	return s.dispatch(false, source)
}

// Raw supplies the separate plan replay observations.
func (s *runtimeReadTestTransaction) Raw(statement string, _ map[string]any) graph.Result {
	return s.dispatch(true, statement)
}

// TestPostgresReadMeasurementAttestation keeps receipt stabilization excluded
// from timing and completes an armed receipt even when its read is canceled.
func TestPostgresReadMeasurementAttestation(t *testing.T) {
	const (
		sql        = "select 1"
		iterations = 2
	)
	for _, cancelTimedRead := range []bool{false, true} {
		t.Run(strconv.FormatBool(cancelTimedRead), func(t *testing.T) {
			var (
				ctx, cancel = context.WithCancel(t.Context())
				reads       int
			)
			defer cancel()
			attestor := &runtimeReadTestAttestor{
				t: t,
			}
			database := &runtimeReadTestDatabase{
				checkOptions: func(pg.Config) {},
				dispatch: func(raw bool, statement string) graph.Result {
					require.True(t, raw)
					require.Equal(t, sql, statement)
					reads++
					if cancelTimedRead && reads == 3 {
						cancel()
						return graph.NewErrorResult(ctx.Err())
					}
					return &scaleWriteTestResult{
						rows: [][]any{{int64(1)}},
					}
				},
			}
			count, rows, stats, err := measureRawSQLWithWarmupsAndAttestation(ctx, database, sql, nil,
				ExpectedResult{
					ScalarInt: int64Pointer(1),
				}, nil, 0, iterations, attestor)

			if cancelTimedRead {
				require.ErrorIs(t, err, context.Canceled)
				require.Zero(t, count)
				require.Empty(t, rows)
				require.Empty(t, stats.Samples)
				require.Equal(t, []int{0, 1}, attestor.completed, "completion runs after the canceled read")
			} else {
				require.NoError(t, err)
				require.EqualValues(t, 1, count)
				require.Equal(t, []string{"[1]"}, rows)
				require.NotNil(t, stats.ReceiptStabilization)
				require.Equal(t, "0", stats.ReceiptStabilization.InvocationID)
				require.Len(t, stats.Samples, iterations+1)
				require.Empty(t, stats.Samples[0].RuntimeAttestation, "cold read has no timed receipt")
				for i, sample := range stats.Samples[1:] {
					require.Equal(t, strconv.Itoa(i+1), sample.RuntimeInvocationID)
					require.Equal(t, "timed_invocation", sample.RuntimeAttestation)
					require.Len(t, sample.RuntimeReceiptEvents, 1)
				}
				require.Equal(t, []int{0, 1, 2}, attestor.completed)
			}
			require.Equal(t, attestor.armed, attestor.completed)
		})
	}
}

// runtimeReadTestAttestor observes whether measurement balances every receipt.
type runtimeReadTestAttestor struct {
	// t reports failures if receipt cleanup inherits a canceled context.
	t *testing.T
	// armed lists receipt invocations started by measurement.
	armed []int
	// completed lists receipt invocations read after each result closes.
	completed []int
}

// Begin records the receipt that the next read can publish.
func (s *runtimeReadTestAttestor) Begin(_ context.Context, invocation int) error {
	s.armed = append(s.armed, invocation)
	return nil
}

// Complete returns distinct evidence for each cold-excluded or timed invocation.
func (s *runtimeReadTestAttestor) Complete(ctx context.Context, invocation int) (timedReadAttestation, error) {
	require.NoError(s.t, ctx.Err())
	s.completed = append(s.completed, invocation)

	id := strconv.Itoa(invocation)
	return timedReadAttestation{
		InvocationID: id,
		Events: []RuntimeReceiptEvent{{
			InvocationID: id,
			Ordinal:      1,
		}},
	}, nil
}

// TestMeasureWriteCypherRollsBackWarmupAndEveryIteration verifies matched/affected/post-state measurements, cold-versus-warm classification, and rollback after every sampled mutation.
func TestMeasureWriteCypherRollsBackWarmupAndEveryIteration(t *testing.T) {
	database := &scaleWriteTestDatabase{
		nodes:         2,
		relationships: 3,
		deleteCount:   1,
	}
	postStateCount := int64(2)
	scenario := resolvedWriteScenario{
		SelectionCypher:  "selection",
		AffectedEntity:   "relationship",
		ExpectedMatched:  1,
		ExpectedAffected: 1,
		PostState: []resolvedStateQuery{{
			Name:     "surviving relationships",
			Cypher:   "relationship count",
			Expected: ExpectedResult{ScalarInt: &postStateCount},
		}},
	}

	measurement, stats, err := measureWriteCypher(context.Background(), database, "delete", nil, scenario, 2)

	require.NoError(t, err)
	require.Equal(t, int64(1), measurement.Matched)
	require.Equal(t, int64(1), measurement.Affected)
	require.Equal(t, int64(2), *measurement.PostState[0].ScalarInt)
	require.Equal(t, 2, stats.Iterations)
	require.Len(t, stats.Samples, 3)
	require.Equal(t, "cold", stats.Samples[0].Classification)
	require.Equal(t, "warm", stats.Samples[1].Classification)
	require.Equal(t, 3, database.writeTransactions)
	require.Equal(t, int64(3), database.relationships, "every write transaction must roll back")
}

// TestMeasureWriteCypherRecordsConfiguredUntimedWarmups verifies that configured warmups execute transactions and update metadata without entering the timing sample set.
func TestMeasureWriteCypherRecordsConfiguredUntimedWarmups(t *testing.T) {
	database := &scaleWriteTestDatabase{
		nodes:         2,
		relationships: 3,
		deleteCount:   1,
	}
	scenario := resolvedWriteScenario{
		SelectionCypher:  "selection",
		AffectedEntity:   "relationship",
		ExpectedMatched:  1,
		ExpectedAffected: 1,
	}

	_, stats, err := measureWriteCypherWithWarmups(context.Background(), database, "delete", nil, scenario, 2, 1)
	require.NoError(t, err)
	require.Equal(t, 2, stats.WarmupIterations)
	require.Len(t, stats.Samples, 2, "configured warmups must not become samples")
	require.Equal(t, 4, database.writeTransactions, "cold + two warmups + one timed transaction")
}

// TestMeasureWriteCypherRejectsOverBroadMutation verifies that deleting more relationships than declared fails validation and leaves the fixture unchanged.
func TestMeasureWriteCypherRejectsOverBroadMutation(t *testing.T) {
	database := &scaleWriteTestDatabase{
		nodes:         2,
		relationships: 3,
		deleteCount:   2,
	}
	scenario := resolvedWriteScenario{
		SelectionCypher:  "selection",
		AffectedEntity:   "relationship",
		ExpectedMatched:  1,
		ExpectedAffected: 1,
		PostState: []resolvedStateQuery{{
			Name:     "survivors",
			Cypher:   "relationship count",
			Expected: ExpectedResult{RowCount: int64Pointer(1)},
		}},
	}

	_, _, err := measureWriteCypher(context.Background(), database, "delete", nil, scenario, 1)
	require.ErrorContains(t, err, "expected 1 affected relationships, got 2")
	require.Equal(t, int64(3), database.relationships)
}

// TestMeasureWriteCypherRejectsUnderBroadMutation verifies that deleting fewer relationships than declared fails validation and leaves the fixture unchanged.
func TestMeasureWriteCypherRejectsUnderBroadMutation(t *testing.T) {
	database := &scaleWriteTestDatabase{
		nodes:         2,
		relationships: 3,
		deleteCount:   0,
	}
	scenario := resolvedWriteScenario{
		SelectionCypher:  "selection",
		AffectedEntity:   "relationship",
		ExpectedMatched:  1,
		ExpectedAffected: 1,
		PostState: []resolvedStateQuery{{
			Name:     "survivors",
			Cypher:   "relationship count",
			Expected: ExpectedResult{RowCount: int64Pointer(1)},
		}},
	}

	_, _, err := measureWriteCypher(context.Background(), database, "delete", nil, scenario, 1)
	require.ErrorContains(t, err, "expected 1 affected relationships, got 0")
	require.Equal(t, int64(3), database.relationships)
}

// int64Pointer returns a pointer to the supplied integer for optional expectations.
func int64Pointer(value int64) *int64 {
	return &value
}

// scaleWriteTestDatabase models mutable entity counts and rollback boundaries for write measurements.
type scaleWriteTestDatabase struct {
	// Database supplies methods outside the transaction interaction under test.
	graph.Database

	// nodes is the mutable node cardinality visible to count queries.
	nodes int64

	// relationships is the mutable relationship cardinality restored on rollback.
	relationships int64

	// deleteCount controls how many relationships the synthetic mutation removes.
	deleteCount int64

	// writeTransactions counts cold, warmup, and measured transaction attempts.
	writeTransactions int
}

// WriteTransaction runs the delegate and restores entity counts when its sentinel error requests rollback.
func (s *scaleWriteTestDatabase) WriteTransaction(_ context.Context, delegate graph.TransactionDelegate, _ ...graph.TransactionOption) error {
	s.writeTransactions++
	originalNodes := s.nodes
	originalRelationships := s.relationships
	err := delegate(&scaleWriteTestTransaction{database: s})
	if err != nil {
		s.nodes = originalNodes
		s.relationships = originalRelationships
	}

	return err
}

// scaleWriteTestTransaction interprets the synthetic selection, deletion, and post-state query names used by write measurements.
type scaleWriteTestTransaction struct {
	// Transaction supplies operations outside the query and count surfaces under test.
	graph.Transaction

	// database owns the mutable cardinalities affected by synthetic queries.
	database *scaleWriteTestDatabase
}

// Query maps synthetic query names to selection rows, cardinality mutation, post-state counts, or a terminal error.
func (s *scaleWriteTestTransaction) Query(cypher string, _ map[string]any) graph.Result {
	switch cypher {
	case "selection":
		return &scaleWriteTestResult{rows: [][]any{{int64(1)}}}
	case "delete":
		s.database.relationships -= s.database.deleteCount
		return &scaleWriteTestResult{}
	case "relationship count":
		return &scaleWriteTestResult{rows: [][]any{{s.database.relationships}}}
	default:
		return &scaleWriteTestResult{err: errors.New("unexpected query")}
	}
}

// Nodes returns the current node-cardinality snapshot used to compute affected entities.
func (s *scaleWriteTestTransaction) Nodes() graph.NodeQuery {
	return &scaleWriteTestNodeQuery{count: s.database.nodes}
}

// Relationships returns the current relationship-cardinality snapshot used to compute affected entities.
func (s *scaleWriteTestTransaction) Relationships() graph.RelationshipQuery {
	return &scaleWriteTestRelationshipQuery{count: s.database.relationships}
}

// scaleWriteTestNodeQuery exposes a fixed node cardinality through the graph query interface.
type scaleWriteTestNodeQuery struct {
	// NodeQuery supplies query methods other than Count.
	graph.NodeQuery

	// count is the node cardinality returned to mutation accounting.
	count int64
}

// Count returns the node snapshot without a query failure.
func (s *scaleWriteTestNodeQuery) Count() (int64, error) {
	return s.count, nil
}

// scaleWriteTestRelationshipQuery exposes a fixed relationship cardinality through the graph query interface.
type scaleWriteTestRelationshipQuery struct {
	// RelationshipQuery supplies query methods other than Count.
	graph.RelationshipQuery

	// count is the relationship cardinality returned to mutation accounting.
	count int64
}

// Count returns the relationship snapshot without a query failure.
func (s *scaleWriteTestRelationshipQuery) Count() (int64, error) {
	return s.count, nil
}

// scaleWriteTestResult iterates configured rows and errors for write-measurement tests.
type scaleWriteTestResult struct {
	// rows contains the synthetic values exposed by iteration.
	rows [][]any

	// idx is the one-based cursor position after a successful Next call.
	idx int

	// err is returned after iteration completes.
	err error
}

// Next advances the one-based cursor while synthetic rows remain.
func (s *scaleWriteTestResult) Next() bool {
	if s.idx >= len(s.rows) {
		return false
	}
	s.idx++
	return true
}

// Keys returns no column names because write-measurement observations consume values positionally.
func (s *scaleWriteTestResult) Keys() []string {
	return nil
}

// Values returns the current synthetic row or nil before and after valid iteration.
func (s *scaleWriteTestResult) Values() []any {
	if s.idx == 0 || s.idx > len(s.rows) {
		return nil
	}

	return s.rows[s.idx-1]
}

// Mapper returns the zero mapper because the synthetic rows contain primitive counts only.
func (s *scaleWriteTestResult) Mapper() graph.ValueMapper {
	return graph.ValueMapper{}
}

// Scan satisfies graph.Result; these tests consume rows through Values.
func (s *scaleWriteTestResult) Scan(...any) error {
	return nil
}

// Error returns the configured terminal iterator error.
func (s *scaleWriteTestResult) Error() error {
	return s.err
}

// Close satisfies graph.Result; this fake owns no resource.
func (s *scaleWriteTestResult) Close() {}
