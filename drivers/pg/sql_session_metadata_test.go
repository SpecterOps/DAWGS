package pg

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/pashagolub/pgxmock/v6"
	"github.com/specterops/dawgs/graph"
	"github.com/stretchr/testify/require"
)

const (
	// metadataCompletionKindID is a private registration completed by the SQL owner.
	metadataCompletionKindID int16 = 12
)

// metadataCompletionTransaction observes SQL ordering without replacing the lifecycle under test.
type metadataCompletionTransaction struct {
	// Tx supplies statement and completion expectations for the same SQL unit.
	pgx.Tx

	// beforeCommit observes drained streams and unpublished metadata at the actual SQL boundary.
	beforeCommit func()

	// beforeRollback observes metadata before unfinished SQL has been rolled back.
	beforeRollback func()

	// commits counts actual commit calls, including accidental replay.
	commits int
}

// Commit records the actual SQL boundary before forwarding its authoritative response.
func (s *metadataCompletionTransaction) Commit(ctx context.Context) error {
	s.commits++
	if s.beforeCommit != nil {
		s.beforeCommit()
	}
	return s.Tx.Commit(ctx)
}

// Rollback observes cleanup before forwarding to the existing SQL unit.
func (s *metadataCompletionTransaction) Rollback(ctx context.Context) error {
	if s.beforeRollback != nil {
		s.beforeRollback()
	}
	return s.Tx.Rollback(ctx)
}

// metadataCompletionConnection checks binding completion before returning the physical lease.
type metadataCompletionConnection struct {
	// sqlSessionTestConnection retains real session cleanup and lease accounting.
	*sqlSessionTestConnection

	// beforeRelease checks that SQL and metadata have finished while the lease is still held.
	beforeRelease func()
}

// Release observes lifecycle ordering before returning the test lease.
func (s metadataCompletionConnection) Release() {
	s.beforeRelease()
	s.sqlSessionTestConnection.Release()
}

// registerMetadataCompletionKind stages a real metadata registration through the supplied session.
func registerMetadataCompletionKind(t *testing.T, fixture metadataParityFixture) {
	t.Helper()

	fixture.sql.ExpectQuery(kindMetadataTestInsert).WithArgs(pgx.NamedArgs{"name": "Private"}).
		WillReturnRows(pgxmock.NewRows([]string{"id"}).AddRow(metadataCompletionKindID)).RowsWillBeClosed()
	ids, err := fixture.metadata.AssertKinds(context.Background(), graph.Kinds{graph.StringKind("Private")})
	require.NoError(t, err)
	require.Equal(t, []int16{metadataCompletionKindID}, ids)
	require.NotContains(t, fixture.manager.GetKindIDsByKind(), metadataCompletionKindID)
}

// TestSQLSessionMetadataCompletionOrder proves rows, SQL, metadata, guard cleanup and lease return remain distinct boundaries.
func TestSQLSessionMetadataCompletionOrder(t *testing.T) {
	for _, action := range []string{"commit", "finish", "release"} {
		t.Run(action, func(t *testing.T) {
			fixture := newMetadataParityFixture(t, metadataParityConfig{
				supplied: true,
			})
			registerMetadataCompletionKind(t, fixture)
			fixture.sql.ExpectQuery("select pending").WillReturnRows(pgxmock.NewRows([]string{"value"}).AddRow(1)).RowsWillBeClosed()
			_, err := fixture.session.QuerySQL(context.Background(), "select pending")
			require.NoError(t, err)

			beforeSQL := func() {
				require.Empty(t, fixture.session.rows, "streams drain before SQL completion")
				require.False(t, fixture.metadata.finished, "metadata follows SQL completion")
				require.NotContains(t, fixture.manager.GetKindIDsByKind(), metadataCompletionKindID)
			}
			tx := &metadataCompletionTransaction{
				Tx:             fixture.session.tx,
				beforeCommit:   beforeSQL,
				beforeRollback: beforeSQL,
			}
			fixture.session.tx = tx
			connection := fixture.session.connection.(*sqlSessionTestConnection)
			fixture.session.connection = metadataCompletionConnection{
				sqlSessionTestConnection: connection,
				beforeRelease: func() {
					require.True(t, fixture.metadata.finished)
					require.Empty(t, fixture.session.metadata)
					require.Empty(t, fixture.session.rows)
				},
			}
			if action == "commit" {
				fixture.sql.ExpectCommit()
				for range 2 {
					outcome, err := fixture.session.CommitSQL(context.Background())
					require.NoError(t, err)
					require.Equal(t, CommitSucceeded, outcome)
				}
				require.Equal(t, 1, tx.commits)
				require.Equal(t, graph.StringKind("Private"), fixture.manager.GetKindIDsByKind()[metadataCompletionKindID])
			} else {
				fixture.sql.ExpectRollback()
				if action == "finish" {
					fixture.session.FinishSQL()
				} else {
					fixture.session.Release()
				}
				require.NotContains(t, fixture.manager.GetKindIDsByKind(), metadataCompletionKindID)
			}
			require.True(t, fixture.metadata.finished)
			require.Empty(t, fixture.session.metadata)
			if action != "release" {
				require.Zero(t, connection.releases, "metadata finishes before the caller releases scope guards")
			}
			fixture.session.Release()
			require.Equal(t, 1, connection.releases)
		})
	}
}

// TestSQLSessionMetadataFailurePaths rejects suppressed setup, statement, row and cancellation errors without publishing private kinds.
func TestSQLSessionMetadataFailurePaths(t *testing.T) {
	for _, failure := range []string{"setup", "statement", "rows", "scan", "deadline", "delegate"} {
		t.Run(failure, func(t *testing.T) {
			fixture := newMetadataParityFixture(t, metadataParityConfig{
				supplied: true,
			})
			registerMetadataCompletionKind(t, fixture)
			cause := errors.New("operation failed")
			ctx := context.Background()
			switch failure {
			case "setup":
				// A nil manager fails before catalog SQL; ignoring it must still reject the unit.
				var missing *SchemaManager
				_, err := missing.BindMetadata(ctx, fixture.session, nil)
				require.ErrorIs(t, err, ErrMetadataSessionRequired)
				cause = ErrMetadataSessionRequired
			case "statement":
				fixture.sql.ExpectExec("bad statement").WillReturnError(cause)
				_, err := fixture.session.ExecSQL(ctx, "bad statement")
				require.ErrorIs(t, err, cause)
			case "rows":
				fixture.sql.ExpectQuery("select rows").WillReturnRows(pgxmock.NewRows([]string{"value"}).AddRow(1).RowError(0, cause)).RowsWillBeClosed()
				rows, err := fixture.session.QuerySQL(ctx, "select rows")
				require.NoError(t, err)
				for rows.Next() {
				}
			case "scan":
				fixture.sql.ExpectQuery("select rows").WillReturnRows(pgxmock.NewRows([]string{"value"}).AddRow("invalid integer")).RowsWillBeClosed()
				rows, err := fixture.session.QuerySQL(ctx, "select rows")
				require.NoError(t, err)
				require.True(t, rows.Next())
				var number int
				cause = rows.Scan(&number)
				require.Error(t, cause)
			case "deadline":
				bounded, cancel := context.WithCancel(ctx)
				cancel()
				ctx, cause = bounded, context.Canceled
			case "delegate":
				// Existing delegate error cleanup calls FinishSQL instead of attempting a commit.
				fixture.sql.ExpectRollback()
				fixture.session.FinishSQL()
			}
			if failure != "delegate" {
				outcome, err := fixture.session.CommitSQL(ctx)
				require.Equal(t, CommitRejected, outcome)
				require.ErrorIs(t, err, cause)
			}
			require.True(t, fixture.metadata.finished)
			require.Empty(t, fixture.session.metadata)
			require.NotContains(t, fixture.manager.GetKindIDsByKind(), metadataCompletionKindID)
		})
	}
}

// TestSQLSessionMetadataBindingSetupFailureFinishesHiddenViews covers cleanup when no completed binding reaches the caller.
func TestSQLSessionMetadataBindingSetupFailureFinishesHiddenViews(t *testing.T) {
	fixture := newMetadataParityFixture(t, metadataParityConfig{
		supplied: true,
	})
	fixture.sql.ExpectQuery("select starts_snapshot").WillReturnRows(pgxmock.NewRows([]string{"value"}).AddRow(1)).RowsWillBeClosed()
	rows, err := fixture.session.QuerySQL(context.Background(), "select starts_snapshot")
	require.NoError(t, err)
	rows.Close()
	cause := errors.New("catalog unavailable")
	fixture.sql.ExpectQuery(kindMetadataTestCatalog).WillReturnError(cause)
	failed, err := fixture.manager.BindMetadata(context.Background(), fixture.session, nil)
	require.ErrorIs(t, err, cause)
	require.Nil(t, failed)
	require.Len(t, fixture.session.metadata, 2, "the owner retains partial setup for cleanup")
	partial := fixture.session.metadata[1]
	outcome, err := fixture.session.CommitSQL(context.Background())
	require.Equal(t, CommitRejected, outcome)
	require.ErrorIs(t, err, cause)
	require.True(t, fixture.metadata.finished)
	require.True(t, partial.finished)
	require.Empty(t, fixture.session.metadata)
}

// TestSQLSessionMetadataMultipleViewsUseActualReceipt completes all bindings without requiring caller-supplied outcomes.
func TestSQLSessionMetadataMultipleViewsUseActualReceipt(t *testing.T) {
	for _, unknown := range []bool{false, true} {
		t.Run(map[bool]string{false: "success", true: "unknown"}[unknown], func(t *testing.T) {
			fixture := newMetadataParityFixture(t, metadataParityConfig{
				supplied: true,
			})
			second, err := fixture.manager.BindMetadata(context.Background(), fixture.session, &metadataParityMutation{})
			require.NoError(t, err)
			registerMetadataCompletionKind(t, fixture)
			fixture.sql.ExpectQuery(kindMetadataTestInsert).WithArgs(pgx.NamedArgs{"name": "Second"}).
				WillReturnRows(pgxmock.NewRows([]string{"id"}).AddRow(int16(13))).RowsWillBeClosed()
			_, err = second.AssertKinds(context.Background(), graph.Kinds{graph.StringKind("Second")})
			require.NoError(t, err)
			commit := fixture.sql.ExpectCommit()
			cause := errors.New("connection lost during commit")
			if unknown {
				commit.WillReturnError(cause)
			}
			for range 2 {
				outcome, err := fixture.session.CommitSQL(context.Background())
				if unknown {
					require.Equal(t, CommitUnknown, outcome)
					require.ErrorIs(t, err, cause)
				} else {
					require.Equal(t, CommitSucceeded, outcome)
					require.NoError(t, err)
				}
			}
			require.True(t, fixture.metadata.finished)
			require.True(t, second.finished)
			require.Empty(t, fixture.session.metadata)
			for _, id := range []int16{metadataCompletionKindID, 13} {
				_, published := fixture.manager.GetKindIDsByKind()[id]
				require.Equal(t, !unknown, published)
			}
			if unknown {
				require.True(t, fixture.manager.kindCache.pending())
				epoch := fixture.manager.kindCache.current.Load().epoch
				fixture.session.FinishSQL()
				require.Equal(t, epoch, fixture.manager.kindCache.current.Load().epoch, "cleanup cannot replay uncertainty invalidation")
			}
		})
	}
}

// TestSQLSessionMetadataRequiresMutationSQL prevents registrations outside the SQL unit whose receipt would own them.
func TestSQLSessionMetadataRequiresMutationSQL(t *testing.T) {
	fixture := newMetadataParityFixture(t, metadataParityConfig{
		supplied: true,
	})
	fixture.sql.ExpectRollback()
	require.NoError(t, fixture.session.tx.Rollback(context.Background()))
	fixture.session.tx = nil
	_, err := fixture.metadata.AssertKinds(context.Background(), graph.Kinds{graph.StringKind("Private")})
	require.ErrorIs(t, err, ErrSQLTransactionRequired)
	outcome, err := fixture.session.CommitSQL(context.Background())
	require.Equal(t, CommitRejected, outcome)
	require.ErrorIs(t, err, ErrSQLTransactionRequired)
	require.True(t, fixture.metadata.finished)
	require.Empty(t, fixture.session.metadata)
	require.Empty(t, fixture.sql.statements)
}

// TestSQLSessionMetadataBeginFailureFinishesItsBindings covers metadata established before a failed SQL begin.
func TestSQLSessionMetadataBeginFailureFinishesItsBindings(t *testing.T) {
	fixture := newSQLSessionFixture(t, Config{})
	manager := testKindManager(t)
	manager.pool = &pgxpool.Pool{}
	fixture.session.pool = manager.pool
	require.True(t, manager.kindCache.replace(manager.kindCache.current.Load(), manager.kindCache.requested.Load(),
		map[graph.Kind]int16{graph.StringKind("Known"): operationTestKindID}, false, manager.invalidateKindTranslations))
	metadata, err := manager.BindMetadata(context.Background(), fixture.session, nil)
	require.NoError(t, err)
	cause := errors.New("begin response unavailable")
	fixture.connection.ExpectBegin().WillReturnError(cause)
	require.ErrorIs(t, fixture.session.BeginSQL(context.Background()), cause)
	fixture.session.FinishSQL()
	require.True(t, metadata.finished)
	require.Empty(t, fixture.session.metadata)
	require.Equal(t, graph.StringKind("Known"), manager.GetKindIDsByKind()[operationTestKindID])
	fixture.session.Release()
	require.Equal(t, 1, fixture.connection.discards)
}

// TestSQLSessionMetadataRollbackFailureDiscardsPrivateState finishes bindings before discarding an uncertain connection.
func TestSQLSessionMetadataRollbackFailureDiscardsPrivateState(t *testing.T) {
	fixture := newMetadataParityFixture(t, metadataParityConfig{
		supplied: true,
	})
	registerMetadataCompletionKind(t, fixture)
	fixture.sql.ExpectRollback().WillReturnError(errors.New("rollback response unavailable"))
	fixture.session.FinishSQL()
	require.True(t, fixture.metadata.finished)
	require.Empty(t, fixture.session.metadata)
	require.NotContains(t, fixture.manager.GetKindIDsByKind(), metadataCompletionKindID)
	fixture.session.Release()
	connection := fixture.session.connection.(*sqlSessionTestConnection)
	require.Equal(t, 1, connection.discards)
	require.Equal(t, 1, connection.releases)
}

// TestSQLSessionMetadataDrainDeadlineCompletesWithoutPublication keeps rejected-before-COMMIT metadata separate from physical connection retirement.
func TestSQLSessionMetadataDrainDeadlineCompletesWithoutPublication(t *testing.T) {
	fixture := newMetadataParityFixture(t, metadataParityConfig{
		supplied: true,
	})
	registerMetadataCompletionKind(t, fixture)
	connection := fixture.session.connection.(*sqlSessionTestConnection)
	stallSQLSessionRows(t, sqlSessionFixture{
		session:    fixture.session,
		connection: connection,
	})
	ctx, cancel := context.WithTimeout(context.Background(), sqlSessionTestCommitDrainTimeout)
	defer cancel()
	started := time.Now()
	outcome, err := fixture.session.CommitSQL(ctx)
	require.Equal(t, CommitRejected, outcome)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Less(t, time.Since(started), sqlSessionCleanupTimeout)
	require.True(t, fixture.metadata.finished)
	require.Empty(t, fixture.session.metadata)
	require.NotContains(t, fixture.manager.GetKindIDsByKind(), metadataCompletionKindID)
	require.Zero(t, connection.releases)
	fixture.session.Release()
	require.Equal(t, 1, connection.discards)
	require.Equal(t, 1, connection.releases)
}

// TestOrdinaryMetadataCompletionCanStartAnotherUnit keeps reused native batch wrappers from suppressing the next unit's publication.
func TestOrdinaryMetadataCompletionCanStartAnotherUnit(t *testing.T) {
	fixture := newMetadataParityFixture(t, metadataParityConfig{})
	for index, kind := range (graph.Kinds{graph.StringKind("First"), graph.StringKind("Second")}) {
		fixture.owner.setSQLTransaction(fixture.sql)
		id := metadataCompletionKindID + int16(index)
		fixture.sql.ExpectQuery(kindMetadataTestInsert).WithArgs(pgx.NamedArgs{"name": kind.String()}).
			WillReturnRows(pgxmock.NewRows([]string{"id"}).AddRow(id)).RowsWillBeClosed()
		_, err := fixture.owner.kindMapper.AssertKinds(context.Background(), graph.Kinds{kind})
		require.NoError(t, err)
		fixture.commit(t, nil)
		require.Equal(t, kind, fixture.manager.GetKindIDsByKind()[id])
	}
}

// TestOrdinaryMetadataRollbackDiscardsKinds completes metadata only after the actual SQL rollback.
func TestOrdinaryMetadataRollbackDiscardsKinds(t *testing.T) {
	fixture := newMetadataParityFixture(t, metadataParityConfig{})
	fixture.local.register(graph.StringKind("Private"), metadataCompletionKindID)
	fixture.local.hasUncommittedKinds = true
	fixture.sql.ExpectRollback()
	fixture.owner.tx = &metadataCompletionTransaction{
		Tx: fixture.owner.tx,
		beforeRollback: func() {
			require.False(t, fixture.owner.kindMetadataCompleted)
			require.NotContains(t, fixture.manager.GetKindIDsByKind(), metadataCompletionKindID)
		},
	}

	fixture.owner.Close()

	require.True(t, fixture.owner.kindMetadataCompleted)
	require.NotContains(t, fixture.manager.GetKindIDsByKind(), metadataCompletionKindID)
}

// TestOrdinaryMetadataCommitIsSingleUse preserves explicit graph commit results when delegate completion calls Commit again.
func TestOrdinaryMetadataCommitIsSingleUse(t *testing.T) {
	for _, commitErr := range []error{nil, pgx.ErrTxCommitRollback, errors.New("SQL commit response unavailable")} {
		t.Run(map[CommitOutcome]string{CommitSucceeded: "success", CommitRejected: "rejected", CommitUnknown: "unknown"}[classifySQLCommit(commitErr)], func(t *testing.T) {
			fixture := newMetadataParityFixture(t, metadataParityConfig{})
			fixture.local.register(graph.StringKind("Private"), metadataCompletionKindID)
			fixture.local.hasUncommittedKinds = true
			fixture.sql.ExpectCommit().WillReturnError(commitErr)
			for range 2 {
				require.ErrorIs(t, fixture.owner.Commit(), commitErr)
			}
			require.Equal(t, commitErr == nil, fixture.manager.GetKindIDsByKind()[metadataCompletionKindID] == graph.StringKind("Private"))
		})
	}
}
