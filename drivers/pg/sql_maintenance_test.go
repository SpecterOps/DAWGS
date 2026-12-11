package pg

import (
	"context"
	"errors"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/pashagolub/pgxmock/v6"
	"github.com/specterops/dawgs/drivers/pg/model"
	"github.com/specterops/dawgs/drivers/pg/query"
	"github.com/specterops/dawgs/graph"
	"github.com/stretchr/testify/require"
)

const (
	// maintenanceTestGraph names a graph selected only through a completed SQL unit.
	maintenanceTestGraph = "maintenance_default"

	// maintenanceTestGraphID identifies the selected graph's partition names.
	maintenanceTestGraphID int32 = 19

	// maintenanceTestSelectGraphQuery is the canonical existing-graph metadata lookup.
	maintenanceTestSelectGraphQuery = "select id from graph where name = @name;"

	// maintenanceTestSelectIndexesQuery is the canonical partition definition lookup.
	maintenanceTestSelectIndexesQuery = "select indexdef from pg_indexes where schemaname = 'public' and tablename = @tablename;"

	// maintenanceTestSetLocalQuery models same-session setup before schema storage exists.
	maintenanceTestSetLocalQuery = "set local search_path = public, pg_catalog"

	// maintenanceTestSetupTag is PostgreSQL's successful SET completion status.
	maintenanceTestSetupTag = "SET"

	// maintenanceTestVacuumTag is PostgreSQL's successful VACUUM completion status.
	maintenanceTestVacuumTag = "VACUUM"

	// maintenanceTestCustomBeginQuery proves opaque transaction setup is rejected by these services.
	maintenanceTestCustomBeginQuery = "custom"

	// maintenanceTestReplacementGraph must never replace the first successfully committed default.
	maintenanceTestReplacementGraph = "replacement"
)

// maintenanceSchemaCapture obtains the real embedded DDL without duplicating its source loading rules.
type maintenanceSchemaCapture struct {
	// statement retains the canonical query emitted by the shared schema service.
	statement string
}

// Raw records schema SQL without opening a connection or transaction.
func (s *maintenanceSchemaCapture) Raw(statement string, _ map[string]any) graph.Result {
	s.statement = statement
	return graph.NewErrorResult(errors.New("schema query captured"))
}

// outcomeTestName names SQL receipt controls without depending on their numeric representation.
func outcomeTestName(outcome CommitOutcome) string {
	switch outcome {
	case CommitSucceeded:
		return "commit"

	case CommitRejected:
		return "rollback"

	default:
		return "unknown"
	}
}

// expectMaintenanceIndexes supplies the existing node and edge partition index definitions.
func expectMaintenanceIndexes(connection pgxmock.PgxConnIface) {
	for _, table := range []string{model.NodePartitionTableName(maintenanceTestGraphID), model.EdgePartitionTableName(maintenanceTestGraphID)} {
		connection.ExpectQuery(maintenanceTestSelectIndexesQuery).WithArgs(pgx.NamedArgs{"tablename": table}).WillReturnRows(pgxmock.NewRows([]string{"indexdef"}))
	}
}

// expectMaintenanceGraph selects one existing graph and its empty partition index definitions.
func expectMaintenanceGraph(connection pgxmock.PgxConnIface) {
	connection.ExpectQuery(maintenanceTestSelectGraphQuery).WithArgs(pgx.NamedArgs{"name": maintenanceTestGraph}).WillReturnRows(
		pgxmock.NewRows([]string{"id"}).AddRow(maintenanceTestGraphID),
	)
	expectMaintenanceIndexes(connection)
}

// TestSQLMaintenanceSessionValidation rejects unsafe lease ownership, protocol and lifecycle states.
func TestSQLMaintenanceSessionValidation(t *testing.T) {
	var (
		fixture       = newSQLPoolFixture(t)
		services, err = BindSQLPool(fixture.pool, fixture.manager)
	)
	require.NoError(t, err)

	_, err = services.maintenanceSession(t.Context(), nil, true)
	require.ErrorIs(t, err, ErrSQLPoolMaintenanceSession)

	leased := newSQLSessionFixture(t, Config{})
	_, err = services.maintenanceSession(t.Context(), leased.session, false)
	require.ErrorIs(t, err, ErrSQLPoolMaintenanceSession)

	leased.session.pool = fixture.pool

	_, err = services.maintenanceSession(t.Context(), leased.session, false)
	require.ErrorIs(t, err, ErrSQLPoolMaintenanceSession)

	leased.session.config.QueryExecMode = pgx.QueryExecModeSimpleProtocol

	_, err = services.maintenanceSession(t.Context(), leased.session, true)
	require.ErrorIs(t, err, ErrSQLPoolMaintenanceSession)
	_, err = services.maintenanceSession(t.Context(), leased.session, false)
	require.NoError(t, err)

	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	_, err = services.maintenanceSession(canceled, leased.session, false)
	require.ErrorIs(t, err, context.Canceled)

	leased.session.config.Options.BeginQuery = maintenanceTestCustomBeginQuery

	_, err = services.maintenanceSession(t.Context(), leased.session, false)
	require.ErrorIs(t, err, ErrSQLPoolMaintenanceSession)

	leased.session.config.Options.BeginQuery = ""
	leased.session.FinishSQL()

	_, err = services.maintenanceSession(t.Context(), leased.session, false)
	require.ErrorIs(t, err, ErrSQLPoolMaintenanceSession)

	services.Close()

	_, err = services.maintenanceSession(t.Context(), leased.session, false)
	require.ErrorIs(t, err, ErrSQLPoolClosed)
}

// TestSQLMaintenanceRequiresCallerOwnedSQLUnit forbids implicit schema transactions and transactional optimization.
func TestSQLMaintenanceRequiresCallerOwnedSQLUnit(t *testing.T) {
	var (
		fixture       = newSQLPoolFixture(t)
		services, err = BindSQLPool(fixture.pool, fixture.manager)
	)
	require.NoError(t, err)

	leased := newSQLSessionFixture(t, Config{
		QueryExecMode: pgx.QueryExecModeSimpleProtocol,
	})
	leased.session.pool = fixture.pool

	// No schema SQL or implicit BEGIN is expected on an idle lease.
	require.ErrorIs(t, services.AssertSchema(t.Context(), leased.session, graph.Schema{}), ErrSQLPoolMaintenanceSession)
	require.ErrorIs(t, services.SetDefaultGraph(t.Context(), leased.session, graph.Graph{
		Name: maintenanceTestGraph,
	}), ErrSQLPoolMaintenanceSession)

	leased.connection.ExpectBegin()
	require.NoError(t, leased.session.BeginSQL(t.Context()))

	// An existing caller transaction must never receive VACUUM or concurrent index SQL.
	require.ErrorIs(t, services.OptimizeStorage(t.Context(), leased.session), ErrSQLPoolMaintenanceSession)
	require.Empty(t, leased.session.metadata)

	leased.connection.ExpectRollback()
	leased.session.FinishSQL()
}

// TestSQLMaintenanceSchemaReceipt ties authoritative catalog publication to real commit, rollback and uncertainty.
func TestSQLMaintenanceSchemaReceipt(t *testing.T) {
	for _, outcome := range []CommitOutcome{CommitSucceeded, CommitRejected, CommitUnknown} {
		t.Run(outcomeTestName(outcome), func(t *testing.T) {
			var (
				fixture       = newSQLPoolFixture(t)
				services, err = BindSQLPool(fixture.pool, fixture.manager)
			)
			require.NoError(t, err)

			leased := newSQLSessionFixture(t, Config{
				QueryExecMode: pgx.QueryExecModeSimpleProtocol,
			})
			leased.session.pool = fixture.pool
			leased.connection.ExpectBegin()
			require.NoError(t, leased.session.BeginSQL(t.Context()))
			leased.connection.ExpectExec(maintenanceTestSetLocalQuery).WillReturnResult(pgxmock.NewResult(maintenanceTestSetupTag, 0))
			_, err = leased.session.ExecSQL(t.Context(), maintenanceTestSetLocalQuery)
			require.NoError(t, err)

			var (
				capture    = &maintenanceSchemaCapture{}
				definition = graph.Graph{
					Name:  maintenanceTestGraph,
					Nodes: graph.Kinds{graph.StringKind(sqlPoolTestKind)},
				}
			)
			require.Error(t, query.OnExecutor(capture).CreateSchema())
			leased.connection.ExpectQuery(capture.statement).WillReturnRows(pgxmock.NewRows(nil))
			leased.connection.ExpectQuery(sqlPoolTestCatalogQuery).WillReturnRows(
				pgxmock.NewRows([]string{"id", "name"}).AddRow(sqlPoolTestKindID, sqlPoolTestKind),
			)
			expectMaintenanceGraph(leased.connection)
			expectMaintenanceIndexes(leased.connection)
			leased.connection.ExpectQuery(sqlPoolTestCatalogQuery).WillReturnRows(
				pgxmock.NewRows([]string{"id", "name"}).AddRow(sqlPoolTestKindID, sqlPoolTestKind),
			)
			require.NoError(t, services.AssertSchema(t.Context(), leased.session, graph.Schema{
				Graphs:       []graph.Graph{definition},
				DefaultGraph: definition,
			}))
			require.Empty(t, fixture.manager.GetKindIDsByKind())
			require.Empty(t, fixture.manager.graphs)
			generationBeforeCommit := fixture.manager.compilationCache.Stats().Generation

			switch outcome {
			case CommitSucceeded:
				leased.connection.ExpectCommit()
				receipt, err := leased.session.CommitSQL(t.Context())
				require.NoError(t, err)
				require.Equal(t, outcome, receipt)
				require.Equal(t, graph.StringKind(sqlPoolTestKind), fixture.manager.GetKindIDsByKind()[sqlPoolTestKindID])
				require.Greater(t, fixture.manager.compilationCache.Stats().Generation, generationBeforeCommit)
				require.Contains(t, fixture.manager.graphs, maintenanceTestGraph)

				defaultGraph, selected := fixture.manager.DefaultGraph()
				require.True(t, selected)
				require.Equal(t, maintenanceTestGraph, defaultGraph.Name)

			case CommitRejected:
				leased.connection.ExpectRollback()
				leased.session.FinishSQL()
				require.Empty(t, fixture.manager.GetKindIDsByKind())
				require.Equal(t, generationBeforeCommit, fixture.manager.compilationCache.Stats().Generation)

			case CommitUnknown:
				leased.connection.ExpectCommit().WillReturnError(errors.New("lost commit response"))
				receipt, err := leased.session.CommitSQL(t.Context())
				require.Error(t, err)
				require.Equal(t, outcome, receipt)
				require.Empty(t, fixture.manager.GetKindIDsByKind())
				require.Greater(t, fixture.manager.compilationCache.Stats().Generation, generationBeforeCommit)
			}
		})
	}
}

// TestSQLMaintenanceDDLCompletionRejectsIgnoredError proves late schema failure cannot publish or commit partial state.
func TestSQLMaintenanceDDLCompletionRejectsIgnoredError(t *testing.T) {
	var (
		fixture       = newSQLPoolFixture(t)
		failure       = errors.New("DDL failed at command completion")
		capture       = &maintenanceSchemaCapture{}
		services, err = BindSQLPool(fixture.pool, fixture.manager)
	)
	require.NoError(t, err)

	leased := newSQLSessionFixture(t, Config{
		QueryExecMode: pgx.QueryExecModeSimpleProtocol,
	})
	leased.session.pool = fixture.pool
	leased.connection.ExpectBegin()
	require.NoError(t, leased.session.BeginSQL(t.Context()))
	require.Error(t, query.OnExecutor(capture).CreateSchema())
	leased.connection.ExpectQuery(capture.statement).WillReturnRows(pgxmock.NewRows(nil).CloseError(failure))
	require.ErrorIs(t, services.AssertSchema(t.Context(), leased.session, graph.Schema{}), failure)
	outcome, err := leased.session.CommitSQL(t.Context())
	require.ErrorIs(t, err, failure)
	require.Equal(t, CommitRejected, outcome)

	leased.connection.ExpectRollback()
	leased.session.FinishSQL()
	require.Empty(t, fixture.manager.graphs)
	require.Empty(t, fixture.manager.GetKindIDsByKind())
}

// TestSQLMaintenanceDefaultReceipt preserves first-success immutability and discards failed default selections.
func TestSQLMaintenanceDefaultReceipt(t *testing.T) {
	for _, outcome := range []CommitOutcome{CommitSucceeded, CommitRejected, CommitUnknown} {
		t.Run(outcomeTestName(outcome), func(t *testing.T) {
			var (
				fixture       = newSQLPoolFixture(t)
				services, err = BindSQLPool(fixture.pool, fixture.manager)
			)
			require.NoError(t, err)

			leased := newSQLSessionFixture(t, Config{
				QueryExecMode: pgx.QueryExecModeSimpleProtocol,
			})
			leased.session.pool = fixture.pool
			leased.connection.ExpectBegin()
			require.NoError(t, leased.session.BeginSQL(t.Context()))
			expectMaintenanceGraph(leased.connection)
			require.NoError(t, services.SetDefaultGraph(t.Context(), leased.session, graph.Graph{
				Name: maintenanceTestGraph,
			}))
			_, selected := fixture.manager.DefaultGraph()
			require.False(t, selected)

			if outcome == CommitRejected {
				leased.connection.ExpectRollback()
				leased.session.FinishSQL()
			} else {
				expectation := leased.connection.ExpectCommit()
				if outcome == CommitUnknown {
					expectation.WillReturnError(errors.New("commit response unavailable"))
				}

				receipt, _ := leased.session.CommitSQL(t.Context())
				require.Equal(t, outcome, receipt)
			}

			definition, selected := fixture.manager.DefaultGraph()
			require.Equal(t, outcome == CommitSucceeded, selected)
			if selected {
				require.Equal(t, maintenanceTestGraph, definition.Name)
				fixture.manager.setDefaultGraph(model.Graph{
					Name: maintenanceTestReplacementGraph,
				}, graph.Graph{
					Name: maintenanceTestReplacementGraph,
				})

				current, _ := fixture.manager.DefaultGraph()
				require.Equal(t, definition, current)
			}
		})
	}
}

// TestSQLMaintenanceOptimizationUsesAutocommit proves real SQL-session dispatch without private BEGIN or COMMIT.
func TestSQLMaintenanceOptimizationUsesAutocommit(t *testing.T) {
	var (
		fixture       = newSQLPoolFixture(t)
		services, err = BindSQLPool(fixture.pool, fixture.manager)
	)
	require.NoError(t, err)

	leased := newSQLSessionFixture(t, Config{
		QueryExecMode: pgx.QueryExecModeSimpleProtocol,
	})
	leased.session.pool = fixture.pool
	leased.connection.ExpectQuery(sqlSelectInvalidReindexArtifacts).WillReturnRows(pgxmock.NewRows([]string{"schema", "name", "size"}))
	leased.connection.ExpectExec(optimizeStorageVacuumStatement).WillReturnResult(pgxmock.NewResult(maintenanceTestVacuumTag, 0))
	leased.connection.ExpectQuery(sqlSelectBtreeIndexes).WillReturnRows(pgxmock.NewRows([]string{"schema", "name", "size"}))
	require.NoError(t, services.OptimizeStorage(t.Context(), leased.session))
	require.Nil(t, leased.session.tx)
	require.False(t, leased.session.committed)
}

// TestSQLMaintenanceIgnoredSelectionFailureRejectsCommit prevents a failed service from committing partial work.
func TestSQLMaintenanceIgnoredSelectionFailureRejectsCommit(t *testing.T) {
	var (
		fixture       = newSQLPoolFixture(t)
		services, err = BindSQLPool(fixture.pool, fixture.manager)
	)
	require.NoError(t, err)

	leased := newSQLSessionFixture(t, Config{
		QueryExecMode: pgx.QueryExecModeSimpleProtocol,
	})
	leased.session.pool = fixture.pool
	leased.connection.ExpectBegin()
	require.NoError(t, leased.session.BeginSQL(t.Context()))
	leased.connection.ExpectQuery(maintenanceTestSelectGraphQuery).WithArgs(pgx.NamedArgs{"name": maintenanceTestGraph}).
		WillReturnRows(pgxmock.NewRows([]string{"id"}))
	require.ErrorIs(t, services.SetDefaultGraph(t.Context(), leased.session, graph.Graph{
		Name: maintenanceTestGraph,
	}), pgx.ErrNoRows)

	// No COMMIT is expected: the real SQL owner must reject the latched service error first.
	outcome, err := leased.session.CommitSQL(t.Context())
	require.ErrorIs(t, err, pgx.ErrNoRows)
	require.Equal(t, CommitRejected, outcome)

	leased.connection.ExpectRollback()
	leased.session.FinishSQL()

	_, selected := fixture.manager.DefaultGraph()
	require.False(t, selected)
}
