package pg

import (
	"context"
	"errors"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/pashagolub/pgxmock/v6"
	"github.com/specterops/dawgs/cypher/models/cypher"
	"github.com/specterops/dawgs/drivers/pg/model"
	sql "github.com/specterops/dawgs/drivers/pg/query"
	"github.com/specterops/dawgs/graph"
	"github.com/stretchr/testify/require"
)

const (
	// batchTestGraphID identifies the SQL target independently of lazy selection.
	batchTestGraphID int32 = 9

	// batchTestKindID binds every nonempty test kind to a stable catalog entry.
	batchTestKindID int16 = 4
)

// batchTestKinds supplies only the mapping operations used by buffer SQL.
type batchTestKinds struct {
	// KindMapper makes accidental additional metadata dependencies fail the test.
	KindMapper

	// failure injects a metadata refusal before any graph SQL.
	failure error
}

// AssertKinds retains empty sets and maps every requested kind deterministically.
func (s batchTestKinds) AssertKinds(_ context.Context, kinds graph.Kinds) ([]int16, error) {
	if s.failure != nil {
		return nil, s.failure
	}

	ids := make([]int16, len(kinds))

	for index := range ids {
		ids[index] = batchTestKindID
	}

	return ids, nil
}

// MapKind supports legacy relationship lookup without catalog registration.
func (s batchTestKinds) MapKind(context.Context, graph.Kind) (int16, error) {
	if s.failure != nil {
		return 0, s.failure
	}

	return batchTestKindID, nil
}

// mutationBufferFixture supplies explicit SQL callbacks and observes actual unit boundaries.
type mutationBufferFixture struct {
	// batch is the same concrete buffer used by both driver assemblies.
	batch *MutationBatch

	// sql rejects lifecycle calls or unexpected statements made by shared buffers.
	sql pgxmock.PgxConnIface

	// graph resolves the target partition used by update/upsert SQL.
	graph model.Graph

	// execution retains callbacks that individual tests can fault.
	execution BatchExecution

	// units counts actual operations rather than buffer construction.
	units int

	// targets records lazy graph selection at actual execution time.
	targets []*graph.Graph

	// after injects failure after successful work, like enterprise publication.
	after error
}

// newMutationBufferFixture assembles shared buffers without any private graph transaction.
func newMutationBufferFixture(t *testing.T, threshold int) *mutationBufferFixture {
	t.Helper()

	mock, err := pgxmock.NewConn(pgxmock.QueryMatcherOption(pgxmock.QueryMatcherEqual))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, mock.ExpectationsWereMet()) })
	fixture := &mutationBufferFixture{
		sql: mock,
		graph: model.Graph{
			ID: batchTestGraphID,
			Partitions: model.GraphPartitions{
				Node: model.NewGraphPartition("node_9"),
			},
		},
	}
	fixture.execution = BatchExecution{
		Context:      context.Background(),
		Kinds:        batchTestKinds{},
		ResolveGraph: func() (model.Graph, error) { return fixture.graph, nil },
		ExecSQL:      mock.Exec,
		QuerySQL:     mock.Query,
		CopyFrom:     mock.CopyFrom,
		QueryAST:     func(*cypher.RegularQuery) graph.Result { return graph.NewErrorResult(nil) },
	}
	fixture.batch = NewMutationBatch(context.Background(), graph.BatchConfig{
		BatchSize: threshold,
	},
		func(_ context.Context, target *graph.Graph, work func(BatchExecution) error) error {
			fixture.units++
			fixture.targets = append(fixture.targets, target)
			if err := work(fixture.execution); err != nil {
				return err
			}

			return fixture.after
		})
	t.Cleanup(fixture.batch.Close)
	return fixture
}

// expectNodeInsert validates the number and allocation mode of the next node flush.
func (s *mutationBufferFixture) expectNodeInsert(withIDs bool) {
	if withIDs {
		s.sql.ExpectExec(createNodeWithIDBatchStatement).WithArgs(batchTestGraphID, pgxmock.AnyArg(), pgxmock.AnyArg(), pgxmock.AnyArg()).WillReturnResult(pgxmock.NewResult("INSERT", 1))
	} else {
		s.sql.ExpectExec(createNodeWithoutIDBatchStatement).WithArgs(batchTestGraphID, pgxmock.AnyArg(), pgxmock.AnyArg()).WillReturnResult(pgxmock.NewResult("INSERT", 1))
	}
}

// TestMutationBatchKeepsFirstRunnerFailure covers a failure during reentrant work
// followed by an outer runner failure.
func TestMutationBatchKeepsFirstRunnerFailure(t *testing.T) {
	first := errors.New("first SQL unit failed")
	second := errors.New("outer SQL unit failed")
	var batch *MutationBatch
	calls := 0
	batch = NewMutationBatch(t.Context(), graph.BatchConfig{BatchSize: 1}, func(context.Context, *graph.Graph, func(BatchExecution) error) error {
		calls++
		if calls == 1 {
			_, err := batch.CreateNodes([]*graph.Node{graph.PrepareNode(nil)})
			require.ErrorIs(t, err, first)
			return second
		}
		return first
	})
	defer batch.Close()

	require.NoError(t, batch.CreateNode(graph.PrepareNode(nil)))
	require.ErrorIs(t, batch.Commit(), second)
	require.ErrorIs(t, batch.Commit(), first)
	require.ErrorIs(t, batch.CreateNode(graph.PrepareNode(nil)), first)
	require.Equal(t, 2, calls)
}

// TestMutationBatchOrderingAndLazyGraph proves endpoint ordering, graph-switch flushes and no empty units.
func TestMutationBatchOrderingAndLazyGraph(t *testing.T) {
	var (
		fixture = newMutationBufferFixture(t, 8)

		escaped graph.NodeQuery
	)
	require.Zero(t, fixture.units)
	require.NoError(t, fixture.batch.Commit())
	require.NoError(t, fixture.batch.CreateNode(graph.NewNode(100, graph.NewProperties())))
	require.NoError(t, fixture.batch.CreateNode(graph.NewNode(101, graph.NewProperties())))
	require.NoError(t, fixture.batch.CreateRelationshipByIDs(100, 101, graph.StringKind("Edge"), graph.NewProperties()))
	escaped = fixture.batch.Nodes()
	require.Zero(t, fixture.units)

	fixture.expectNodeInsert(true)
	fixture.sql.ExpectExec(createEdgeBatchStatement).WithArgs(batchTestGraphID, []uint64{100}, []uint64{101}, []int16{batchTestKindID}, pgxmock.AnyArg()).WillReturnResult(pgxmock.NewResult("INSERT", 1))
	fixture.batch.WithGraph(graph.Graph{
		Name: "second",
	})

	require.Equal(t, 2, fixture.units)
	require.Nil(t, fixture.targets[0])
	require.Nil(t, fixture.targets[1])

	require.NoError(t, fixture.batch.CreateNode(graph.PrepareNode(graph.NewProperties())))
	fixture.expectNodeInsert(false)
	require.NoError(t, fixture.batch.Commit())
	require.Equal(t, "second", fixture.targets[2].Name)
	require.NoError(t, fixture.batch.Commit())
	require.Equal(t, 3, fixture.units)
	fixture.batch.Close()
	require.ErrorIs(t, escaped.Delete(), ErrSQLSessionFinished)
	require.ErrorIs(t, fixture.batch.CreateNode(nil), ErrSQLSessionFinished)
	require.ErrorIs(t, fixture.batch.Commit(), ErrSQLSessionFinished)
	require.Equal(t, 3, fixture.units)
}

// TestMutationBatchThresholdAndStickyFailure preserves strict threshold and prevents retries after failure.
func TestMutationBatchThresholdAndStickyFailure(t *testing.T) {
	var (
		fixture = newMutationBufferFixture(t, 1)
		failure = errors.New("publication failed")
	)
	require.NoError(t, fixture.batch.CreateNode(graph.PrepareNode(graph.NewProperties())))
	require.Zero(t, fixture.units)
	fixture.expectNodeInsert(false)
	fixture.after = failure
	require.ErrorIs(t, fixture.batch.CreateNode(graph.PrepareNode(graph.NewProperties())), failure)
	fixture.after = nil
	require.ErrorIs(t, fixture.batch.Commit(), failure)
	require.ErrorIs(t, fixture.batch.DeleteNode(1), failure)
	require.ErrorIs(t, fixture.batch.DeleteRelationship(1), failure)
	require.ErrorIs(t, fixture.batch.UpdateNodes(nil), failure)
	require.ErrorIs(t, fixture.batch.UpdateNodeBy(graph.NodeUpdate{}), failure)
	require.ErrorIs(t, fixture.batch.CreateRelationship(nil), failure)
	require.ErrorIs(t, fixture.batch.UpdateRelationshipBy(graph.RelationshipUpdate{}), failure)
	fixture.batch.WithGraph(graph.Graph{
		Name: "unused",
	})

	require.Nil(t, fixture.batch.target)
	require.Equal(t, 1, fixture.units)
}

// TestMutationBatchBulkIDs requires complete ordinal mapping and hides IDs on any unit failure.
func TestMutationBatchBulkIDs(t *testing.T) {
	for _, mode := range []string{"ordered", "missing", "duplicate", "invalid", "scan", "stream", "query", "publication"} {
		t.Run(mode, func(t *testing.T) {
			var (
				fixture = newMutationBufferFixture(t, 8)
				failure = errors.New("bulk unit failed")
				nodes   = []*graph.Node{graph.PrepareNode(graph.NewProperties()), graph.PrepareNode(graph.NewProperties())}
				rows    = pgxmock.NewRows([]string{"ordinal", "id"}).AddRow(int64(2), int64(202))
			)

			switch mode {
			case "ordered", "publication":
				rows.AddRow(int64(1), int64(201))
			case "duplicate":
				rows.AddRow(int64(2), int64(203))
			case "invalid":
				rows.AddRow(int64(3), int64(203))
			case "scan":
				rows.AddRow("invalid", int64(201))
			case "stream":
				rows.AddRow(int64(1), int64(201)).RowError(1, failure)
			}

			expectation := fixture.sql.ExpectQuery(createNodesReturningIDsStatement).WithArgs(batchTestGraphID, pgxmock.AnyArg(), pgxmock.AnyArg())
			if mode == "query" {
				expectation.WillReturnError(failure)
			} else {
				expectation.WillReturnRows(rows).RowsWillBeClosed()
			}
			if mode == "publication" {
				fixture.after = failure
			}

			ids, err := fixture.batch.CreateNodes(nodes)
			if mode == "ordered" {
				require.NoError(t, err)
				require.Equal(t, []graph.ID{201, 202}, ids)
			} else {
				require.Error(t, err)
				require.Nil(t, ids)
				require.Error(t, fixture.batch.Commit())
			}
			require.Equal(t, graph.UnregisteredNodeID, nodes[0].ID)
			require.Equal(t, 1, fixture.units)
		})
	}
}

// TestMutationBatchUpdatesAndDeletes keeps kind removals and relationship prerequisites in their units.
func TestMutationBatchUpdatesAndDeletes(t *testing.T) {
	var (
		fixture = newMutationBufferFixture(t, 8)
		node    = graph.PrepareNode(graph.NewProperties().Set("name", "one"), graph.StringKind("Added"))
	)
	node.DeleteKinds(graph.StringKind("Removed"))
	require.NoError(t, fixture.batch.UpdateNodeBy(graph.NodeUpdate{
		Node:               node,
		IdentityProperties: []string{"name"},
	}))

	fixture.sql.ExpectQuery(sql.FormatNodeUpsert(fixture.graph, []string{"name"})).WithArgs(batchTestGraphID, pgxmock.AnyArg(), pgxmock.AnyArg()).WillReturnRows(pgxmock.NewRows([]string{"id"}).AddRow(uint64(42))).RowsWillBeClosed()
	fixture.sql.ExpectQuery(sql.FormatNodesUpdate(fixture.graph)).WithArgs([]graph.ID{42}, []string{"{}"}, []string{"{4}"}, pgxmock.AnyArg(), pgxmock.AnyArg()).WillReturnRows(pgxmock.NewRows(nil)).RowsWillBeClosed()
	require.NoError(t, fixture.batch.Commit())
	require.Equal(t, 1, fixture.units)

	require.NoError(t, fixture.batch.UpdateNodes([]*graph.Node{graph.NewNode(42, graph.NewProperties().Set("updated", true))}))
	fixture.sql.ExpectQuery(sql.FormatNodesUpdate(fixture.graph)).WithArgs(pgxmock.AnyArg(), pgxmock.AnyArg(), pgxmock.AnyArg(), pgxmock.AnyArg(), pgxmock.AnyArg()).WillReturnRows(pgxmock.NewRows(nil)).RowsWillBeClosed()
	require.NoError(t, fixture.batch.DeleteNode(43))
	require.NoError(t, fixture.batch.DeleteRelationship(44))
	fixture.sql.ExpectExec(deleteNodeWithIDStatement).WithArgs([]graph.ID{43}).WillReturnResult(pgxmock.NewResult("DELETE", 1))
	fixture.sql.ExpectExec(deleteEdgeWithIDStatement).WithArgs([]graph.ID{44}).WillReturnResult(pgxmock.NewResult("DELETE", 1))
	require.NoError(t, fixture.batch.Commit())
	require.Equal(t, 4, fixture.units)
}

// TestMutationBatchCopyStaysInsideUnit verifies staging, COPY and MERGE have no independent completion.
func TestMutationBatchCopyStaysInsideUnit(t *testing.T) {
	for _, mode := range []string{"success", "staging", "copy", "merge"} {
		t.Run(mode, func(t *testing.T) {
			var (
				fixture = newMutationBufferFixture(t, 8)
				failure = errors.New("COPY unit failed")
				staging = fixture.sql.ExpectExec(sql.FormatCreateNodeUpdateStagingTable(sql.NodeUpdateStagingTable))
			)
			if mode == "staging" {
				staging.WillReturnError(failure)
			} else {
				staging.WillReturnResult(pgxmock.NewResult("CREATE TABLE", 0))
				copier := fixture.sql.ExpectCopyFrom(pgx.Identifier{sql.NodeUpdateStagingTable}, sql.NodeUpdateStagingColumns).
					WithRows(pgxmock.NewCopyRows(sql.NodeUpdateStagingColumns...).AddRow(int64(42), "{}", "{}", `{"updated":true}`, "{}"))
				if mode == "copy" {
					copier.WillReturnError(failure)
				} else {
					copier.WillReturnResult(1)
					merge := fixture.sql.ExpectExec(sql.FormatMergeNodeLargeUpdate(fixture.graph, sql.NodeUpdateStagingTable))
					if mode == "merge" {
						merge.WillReturnError(failure)
					} else {
						merge.WillReturnResult(pgxmock.NewResult("MERGE", 1))
					}
				}
			}

			err := fixture.batch.largeUpdate([]*graph.Node{graph.NewNode(42, graph.NewProperties().Set("updated", true))})
			if mode == "success" {
				require.NoError(t, err)
			} else {
				require.ErrorIs(t, err, failure)
			}
			require.Equal(t, 1, fixture.units)
		})
	}
}

// TestMutationBatchImmediateLifetime keeps typed execution and close within each caller-owned unit.
func TestMutationBatchImmediateLifetime(t *testing.T) {
	var (
		fixture = newMutationBufferFixture(t, 8)
		failure = errors.New("typed execution failed")
	)
	fixture.execution.QueryAST = func(syntax *cypher.RegularQuery) graph.Result {
		require.NotNil(t, syntax)
		return graph.NewErrorResult(failure)
	}
	builder := fixture.batch.Relationships()
	require.Zero(t, fixture.units)
	require.ErrorIs(t, builder.Delete(), failure)
	require.ErrorIs(t, fixture.batch.Nodes().Delete(), failure)
	require.ErrorIs(t, fixture.batch.Commit(), failure)
	require.Equal(t, 1, fixture.units)
}

// TestMutationBatchPreparationFailureIsSticky rejects failed metadata and encoding before any SQL write.
func TestMutationBatchPreparationFailureIsSticky(t *testing.T) {
	for _, stage := range []string{"graph lookup", "kind mapping", "property encoding", "nil node"} {
		t.Run(stage, func(t *testing.T) {
			var (
				fixture = newMutationBufferFixture(t, 8)
				failure = errors.New("batch preparation failed")
				node    = graph.PrepareNode(graph.NewProperties(), graph.StringKind("Prepared"))
			)

			switch stage {
			case "graph lookup":
				fixture.execution.ResolveGraph = func() (model.Graph, error) { return model.Graph{}, failure }
			case "kind mapping":
				fixture.execution.Kinds = batchTestKinds{
					failure: failure,
				}
			case "property encoding":
				node.Properties.Set("unsupported", func() {})
			case "nil node":
				node = nil
			}

			ids, err := fixture.batch.CreateNodes([]*graph.Node{node})
			require.Nil(t, ids)
			require.Error(t, err)
			if stage == "graph lookup" || stage == "kind mapping" {
				require.ErrorIs(t, err, failure)
			}
			require.ErrorIs(t, fixture.batch.Commit(), err)
			require.ErrorIs(t, fixture.batch.DeleteNode(1), err)
			require.Equal(t, 1, fixture.units, "preparation failure must prevent retries and SQL writes")
		})
	}
}

// TestMutationBatchRelationshipUpsertUsesResolvedEndpoints keeps prerequisite IDs and edge failures in one unit.
func TestMutationBatchRelationshipUpsertUsesResolvedEndpoints(t *testing.T) {
	for _, stage := range []string{"success", "prerequisite", "relationship"} {
		t.Run(stage, func(t *testing.T) {
			var (
				fixture = newMutationBufferFixture(t, 8)
				failure = errors.New("relationship upsert failed")
				node    = graph.PrepareNode(graph.NewProperties().Set("name", "same"))
				update  = graph.RelationshipUpdate{
					Start:                   node,
					StartIdentityProperties: []string{"name"},
					End:                     node,
					EndIdentityProperties:   []string{"name"},
					Relationship:            graph.PrepareRelationship(graph.NewProperties().Set("updated", true), graph.StringKind("Edge")),
				}
			)
			fixture.graph.Partitions.Edge = model.NewGraphPartition("edge_9")
			require.NoError(t, fixture.batch.UpdateRelationshipBy(update))
			require.Zero(t, fixture.units)

			prerequisite := fixture.sql.ExpectQuery(sql.FormatNodeUpsert(fixture.graph, []string{"name"})).
				WithArgs(batchTestGraphID, []string{"{}"}, pgxmock.AnyArg())
			if stage == "prerequisite" {
				prerequisite.WillReturnError(failure)
			} else {
				prerequisite.WillReturnRows(pgxmock.NewRows([]string{"id"}).AddRow(uint64(42))).RowsWillBeClosed()

				relationship := fixture.sql.ExpectExec(sql.FormatRelationshipPartitionUpsert(fixture.graph, nil)).
					WithArgs(batchTestGraphID, []graph.ID{42}, []graph.ID{42}, []int16{batchTestKindID}, pgxmock.AnyArg())
				if stage == "relationship" {
					relationship.WillReturnError(failure)
				} else {
					relationship.WillReturnResult(pgxmock.NewResult("INSERT", 1))
				}
			}

			if err := fixture.batch.Commit(); stage == "success" {
				require.NoError(t, err)
				require.NoError(t, fixture.batch.Commit())
			} else {
				require.ErrorIs(t, err, failure)
				require.ErrorIs(t, fixture.batch.Commit(), failure)
				require.ErrorIs(t, fixture.batch.DeleteRelationship(42), failure)
			}

			require.Equal(t, 1, fixture.units, "prerequisite upsert and edge write must share one unit without retries")
		})
	}
}
