package pg

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/pashagolub/pgxmock/v6"
	"github.com/stretchr/testify/require"
)

const (
	// sqlSessionTestSelectTag identifies a successful test statement response.
	sqlSessionTestSelectTag = "SELECT 1"

	// sqlSessionTestSelectQuery supplies a bound value without graph schema dependencies.
	sqlSessionTestSelectQuery = "select $1::integer"

	// sqlSessionTestGuardQuery represents session-level work after transaction cleanup.
	sqlSessionTestGuardQuery = "select 1"

	// sqlSessionTestRejectedCode identifies a known integrity rejection.
	sqlSessionTestRejectedCode = "23505"

	// sqlSessionTestInvalidStateCode identifies a rejected transaction state.
	sqlSessionTestInvalidStateCode = "25006"

	// sqlSessionTestFatalCode represents session termination without completion proof.
	sqlSessionTestFatalCode = "57P01"
)

// sqlSessionTestConnection records lease operations around a pgx connection double.
type sqlSessionTestConnection struct {
	// PgxConnIface supplies SQL and transaction expectations without a server.
	pgxmock.PgxConnIface

	// interrupts counts deadline-triggered transport interruptions.
	interrupts int

	// onInterrupt releases a simulated stalled result drain when transport I/O expires.
	onInterrupt func()

	// queryContext captures the owned context passed to the active query.
	queryContext context.Context

	// releases counts returns of the connection lease.
	releases int

	// discards counts destruction attempts before lease return.
	discards int

	// cleanupCanceled records whether rollback inherited canceled operation state.
	cleanupCanceled bool

	// cleanupBounded records whether rollback received a bounded cleanup context.
	cleanupBounded bool

	// arguments retains protocol and binding arguments supplied to connection execution.
	arguments []any
}

// interrupt models a transport deadline without racing pgx state.
func (s *sqlSessionTestConnection) interrupt() error {
	s.interrupts++
	if s.onInterrupt != nil {
		s.onInterrupt()
	}

	return nil
}

// Release records lease return without closing a real connection.
func (s *sqlSessionTestConnection) Release() {
	s.releases++
}

// discard records physical destruction and verifies cleanup is independent and bounded.
func (s *sqlSessionTestConnection) discard(ctx context.Context) error {
	s.discards++
	s.cleanupCanceled = ctx.Err() != nil
	_, s.cleanupBounded = ctx.Deadline()
	return nil
}

// Exec captures protocol arguments before forwarding to the SQL expectation double.
func (s *sqlSessionTestConnection) Exec(ctx context.Context, statement string, arguments ...any) (pgconn.CommandTag, error) {
	s.arguments = arguments
	return s.PgxConnIface.Exec(ctx, statement, arguments...)
}

// Query captures owned result-format and binding arguments before expected execution.
func (s *sqlSessionTestConnection) Query(ctx context.Context, statement string, arguments ...any) (pgx.Rows, error) {
	s.arguments = arguments
	s.queryContext = ctx
	return s.PgxConnIface.Query(ctx, statement, arguments...)
}

// BeginTx wraps only rollback observation while preserving the mock's transaction options.
func (s *sqlSessionTestConnection) BeginTx(ctx context.Context, options pgx.TxOptions) (pgx.Tx, error) {
	if tx, err := s.PgxConnIface.BeginTx(ctx, options); err != nil {
		return nil, err
	} else {
		return sqlSessionTestTransaction{
			Tx:         tx,
			connection: s,
		}, nil
	}
}

// sqlSessionTestTransaction observes rollback context without changing SQL behavior.
type sqlSessionTestTransaction struct {
	// Tx supplies the expected commit and SQL behavior.
	pgx.Tx

	// connection receives cleanup observations from rollback.
	connection *sqlSessionTestConnection
}

// Query records the active transaction query's owned cancellation context.
func (s sqlSessionTestTransaction) Query(ctx context.Context, statement string, arguments ...any) (pgx.Rows, error) {
	s.connection.queryContext = ctx
	return s.Tx.Query(ctx, statement, arguments...)
}

// Rollback captures cleanup context state before forwarding the expected rollback.
func (s sqlSessionTestTransaction) Rollback(ctx context.Context) error {
	s.connection.cleanupCanceled = ctx.Err() != nil
	_, s.connection.cleanupBounded = ctx.Deadline()
	return s.Tx.Rollback(ctx)
}

// sqlSessionFixture owns a reusable session and its connection expectations.
type sqlSessionFixture struct {
	// session is the real reusable lifecycle implementation under test.
	session *pooledSQLSession

	// connection records lease and cleanup activity around expected SQL.
	connection *sqlSessionTestConnection
}

// newSQLSessionFixture supplies SQL expectations and checks cleanup at test completion.
func newSQLSessionFixture(t *testing.T, config Config) sqlSessionFixture {
	t.Helper()

	mock, err := pgxmock.NewConn(pgxmock.QueryMatcherOption(pgxmock.QueryMatcherEqual))
	require.NoError(t, err)

	var (
		connection = &sqlSessionTestConnection{
			PgxConnIface: mock,
		}
		session = newSQLSession(connection, config)
	)
	t.Cleanup(func() {
		session.Release()
		require.NoError(t, mock.ExpectationsWereMet())
	})

	return sqlSessionFixture{
		session:    session,
		connection: connection,
	}
}

// TestRetireSQLSession preserves the lease and receipt while preventing unsafe session reuse.
func TestRetireSQLSession(t *testing.T) {
	t.Run("unfinished SQL", func(t *testing.T) {
		fixture := newSQLSessionFixture(t, Config{})
		fixture.connection.ExpectBegin()
		require.NoError(t, fixture.session.BeginSQL(t.Context()))

		require.NoError(t, RetireSQLSession(fixture.session))
		require.NoError(t, RetireSQLSession(fixture.session))

		_, err := fixture.session.ExecSQL(t.Context(), sqlSessionTestGuardQuery)
		require.ErrorIs(t, err, ErrSQLSessionUncertain)
		require.Zero(t, fixture.connection.releases)

		outcome, err := fixture.session.CommitSQL(t.Context())
		require.Equal(t, CommitRejected, outcome)
		require.ErrorIs(t, err, ErrSQLSessionUncertain)

		fixture.session.FinishSQL()
		fixture.session.Release()

		repeated, repeatedErr := fixture.session.CommitSQL(t.Context())
		require.Equal(t, outcome, repeated)
		require.Same(t, err, repeatedErr)
		require.Equal(t, 1, fixture.connection.discards)
		require.Equal(t, 1, fixture.connection.releases)
		require.True(t, fixture.connection.cleanupBounded)
		require.False(t, fixture.connection.cleanupCanceled)
		require.ErrorIs(t, RetireSQLSession(fixture.session), ErrSQLSessionReleased)
	})

	t.Run("confirmed commit", func(t *testing.T) {
		fixture := newSQLSessionFixture(t, Config{})
		fixture.connection.ExpectBegin()
		fixture.connection.ExpectCommit()
		require.NoError(t, fixture.session.BeginSQL(t.Context()))

		outcome, err := fixture.session.CommitSQL(t.Context())
		require.NoError(t, err)
		require.Equal(t, CommitSucceeded, outcome)

		require.NoError(t, RetireSQLSession(fixture.session))
		outcome, err = fixture.session.CommitSQL(t.Context())
		require.NoError(t, err)
		require.Equal(t, CommitSucceeded, outcome)

		fixture.session.Release()
		require.Equal(t, 1, fixture.connection.discards)
	})

	t.Run("unknown owner", func(t *testing.T) {
		var missing *pooledSQLSession

		require.ErrorIs(t, RetireSQLSession(nil), ErrSQLSessionOwnerRequired)
		require.ErrorIs(t, RetireSQLSession(missing), ErrSQLSessionOwnerRequired)
	})
}

// TestSQLSessionDefersBeginAndKeepsLeaseForGuards checks caller isolation and cleanup boundaries.
func TestSQLSessionDefersBeginAndKeepsLeaseForGuards(t *testing.T) {
	var (
		ctx    = context.Background()
		config = Config{
			Options: pgx.TxOptions{
				IsoLevel:   pgx.RepeatableRead,
				AccessMode: pgx.ReadOnly,
			},
		}
		fixture = newSQLSessionFixture(t, config)
	)

	fixture.connection.ExpectExec(sqlSessionTestGuardQuery).WillReturnResult(pgconn.NewCommandTag(sqlSessionTestSelectTag))
	_, err := fixture.session.ExecSQL(ctx, sqlSessionTestGuardQuery)
	require.NoError(t, err, "workspace work may precede begin")

	fixture.connection.ExpectBeginTx(config.Options)
	require.NoError(t, fixture.session.BeginSQL(ctx))
	require.NoError(t, fixture.session.BeginSQL(ctx), "an active begin does not create a nested transaction")

	fixture.connection.ExpectRollback()
	fixture.session.FinishSQL()
	require.Zero(t, fixture.connection.releases)
	require.ErrorIs(t, fixture.session.BeginSQL(ctx), ErrSQLSessionFinished)

	fixture.connection.ExpectExec(sqlSessionTestGuardQuery).WillReturnResult(pgconn.NewCommandTag(sqlSessionTestSelectTag))
	_, err = fixture.session.ExecSQL(ctx, sqlSessionTestGuardQuery)
	require.NoError(t, err, "session-affine guard cleanup runs before lease return")

	fixture.session.Release()
	fixture.session.Release()
	require.Equal(t, 1, fixture.connection.releases)
	_, err = fixture.session.ExecSQL(ctx, sqlSessionTestGuardQuery)
	require.ErrorIs(t, err, ErrSQLSessionReleased)
}

// TestSQLSessionOwnsFormatsAndArguments protects caller slices and query option stability.
func TestSQLSessionOwnsFormatsAndArguments(t *testing.T) {
	var (
		ctx     = context.Background()
		formats = pgx.QueryResultFormats{pgx.BinaryFormatCode}
		fixture = newSQLSessionFixture(t, Config{
			QueryExecMode:      pgx.QueryExecModeDescribeExec,
			QueryResultFormats: formats,
		})
		arguments = make([]any, 1, 4)
	)
	arguments[0] = 7
	formats[0] = pgx.TextFormatCode

	fixture.connection.ExpectQuery(sqlSessionTestSelectQuery).WithArgs(7).
		WillReturnRows(pgxmock.NewRows([]string{"value"}).AddRow(7)).RowsWillBeClosed()
	rows, err := fixture.session.QuerySQL(ctx, sqlSessionTestSelectQuery, arguments...)
	require.NoError(t, err)
	require.Equal(t, pgx.QueryExecModeDescribeExec, fixture.connection.arguments[0])
	require.Equal(t, pgx.QueryResultFormats{pgx.BinaryFormatCode}, fixture.connection.arguments[1])
	require.Equal(t, []any{7}, arguments)

	require.True(t, rows.Next())
	values, err := rows.Values()
	require.NoError(t, err)
	require.Equal(t, []any{7}, values)

	var number int
	require.NoError(t, rows.Scan(&number))
	require.Equal(t, 7, number)
	rows.Close()
	rows.Close()
	require.Empty(t, fixture.session.rows)

	fixture.connection.arguments[1].(pgx.QueryResultFormats)[0] = pgx.TextFormatCode
	fixture.connection.ExpectQuery(sqlSessionTestSelectQuery).WithArgs(7).
		WillReturnRows(pgxmock.NewRows([]string{"value"}).AddRow(7)).RowsWillBeClosed()
	_, err = fixture.session.QuerySQL(ctx, sqlSessionTestSelectQuery, arguments...)
	require.NoError(t, err)
	require.Equal(t, pgx.QueryResultFormats{pgx.BinaryFormatCode}, fixture.connection.arguments[1])
}

// TestSQLSessionRejectsUnsupportedQueryOptions verifies invalid options reach no SQL and reject commit.
func TestSQLSessionRejectsUnsupportedQueryOptions(t *testing.T) {
	for _, test := range []struct {
		name    string
		config  Config
		options []any
		error   string
	}{
		{
			name:   "unknown mode",
			config: Config{QueryExecMode: pgx.QueryExecMode(100)},
			error:  "unsupported query execution mode",
		},
		{
			name:   "unknown format",
			config: Config{QueryResultFormats: pgx.QueryResultFormats{100}},
			error:  "unsupported query result format",
		},
		{
			name:   "binary exec",
			config: Config{QueryExecMode: pgx.QueryExecModeExec, QueryResultFormats: pgx.QueryResultFormats{pgx.BinaryFormatCode}},
			error:  "does not support binary result formats",
		},
		{
			name:    "binary simple protocol override",
			config:  Config{QueryExecMode: pgx.QueryExecModeDescribeExec, QueryResultFormats: pgx.QueryResultFormats{pgx.BinaryFormatCode}},
			options: []any{pgx.QueryExecModeSimpleProtocol},
			error:   "does not support binary result formats",
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			fixture := newSQLSessionFixture(t, test.config)
			fixture.connection.ExpectBegin()
			require.NoError(t, fixture.session.BeginSQL(t.Context()))

			rows, err := fixture.session.QuerySQL(t.Context(), sqlSessionTestSelectQuery, append(test.options, 7)...)
			require.Nil(t, rows)
			require.ErrorContains(t, err, test.error)
			outcome, commitErr := fixture.session.CommitSQL(t.Context())
			require.Equal(t, CommitRejected, outcome)
			require.ErrorIs(t, commitErr, err)
			fixture.connection.ExpectRollback()
		})
	}
}

// TestSQLSessionClosesOutstandingRowsBeforeCommit prevents busy connections and pins from escaping completion.
func TestSQLSessionClosesOutstandingRowsBeforeCommit(t *testing.T) {
	var (
		ctx     = context.Background()
		fixture = newSQLSessionFixture(t, Config{})
	)
	fixture.connection.ExpectBegin()
	require.NoError(t, fixture.session.BeginSQL(ctx))

	fixture.connection.ExpectQuery(sqlSessionTestGuardQuery).
		WillReturnRows(pgxmock.NewRows([]string{"value"}).AddRow(1)).RowsWillBeClosed()
	_, err := fixture.session.QuerySQL(ctx, sqlSessionTestGuardQuery)
	require.NoError(t, err)

	fixture.connection.ExpectCommit()
	outcome, err := fixture.session.CommitSQL(ctx)
	require.NoError(t, err)
	require.Equal(t, CommitSucceeded, outcome)
	require.Empty(t, fixture.session.rows)

	outcome, err = fixture.session.CommitSQL(ctx)
	require.NoError(t, err)
	require.Equal(t, CommitSucceeded, outcome)
	require.ErrorIs(t, fixture.session.BeginSQL(ctx), ErrSQLSessionFinished)
}

// TestSQLSessionLateRowFailureRejectsCommit latches errors even if the consumer ignores rows.Err.
func TestSQLSessionLateRowFailureRejectsCommit(t *testing.T) {
	var (
		ctx        = context.Background()
		rowFailure = errors.New("stream failed after query returned")
		fixture    = newSQLSessionFixture(t, Config{})
	)
	fixture.connection.ExpectBegin()
	require.NoError(t, fixture.session.BeginSQL(ctx))

	fixture.connection.ExpectQuery(sqlSessionTestGuardQuery).
		WillReturnRows(pgxmock.NewRows([]string{"value"}).AddRow(1).RowError(0, rowFailure)).RowsWillBeClosed()
	rows, err := fixture.session.QuerySQL(ctx, sqlSessionTestGuardQuery)
	require.NoError(t, err)
	for rows.Next() {
		// Deliberately ignore the stream error; completion must still observe it.
	}
	require.Empty(t, fixture.session.rows)

	outcome, err := fixture.session.CommitSQL(ctx)
	require.Equal(t, CommitRejected, outcome)
	require.ErrorIs(t, err, rowFailure)

	fixture.connection.ExpectRollback()
	fixture.session.FinishSQL()
	require.Zero(t, fixture.connection.discards)
}

// TestSQLSessionCleanupOutlivesCanceledOperation uses a fresh bounded rollback context.
func TestSQLSessionCleanupOutlivesCanceledOperation(t *testing.T) {
	var (
		fixture     = newSQLSessionFixture(t, Config{})
		ctx, cancel = context.WithCancel(context.Background())
	)
	defer cancel()

	fixture.connection.ExpectBegin()
	require.NoError(t, fixture.session.BeginSQL(ctx))
	cancel()

	fixture.connection.ExpectRollback()
	fixture.session.FinishSQL()
	require.False(t, fixture.connection.cleanupCanceled)
	require.True(t, fixture.connection.cleanupBounded)
	require.Zero(t, fixture.connection.releases)
}

// TestSQLSessionUncertainCommitDestroysBeforeRelease preserves ambiguity and excludes the connection from reuse.
func TestSQLSessionUncertainCommitDestroysBeforeRelease(t *testing.T) {
	var (
		ctx     = context.Background()
		failure = errors.New("connection lost during commit")
		fixture = newSQLSessionFixture(t, Config{})
	)
	fixture.connection.ExpectBegin()
	require.NoError(t, fixture.session.BeginSQL(ctx))

	fixture.connection.ExpectCommit().WillReturnError(failure)
	outcome, err := fixture.session.CommitSQL(ctx)
	require.Equal(t, CommitUnknown, outcome)
	require.ErrorIs(t, err, failure)
	_, err = fixture.session.ExecSQL(ctx, sqlSessionTestGuardQuery)
	require.ErrorIs(t, err, ErrSQLSessionUncertain)
	require.Zero(t, fixture.connection.discards, "caller still owns its scope until Release")

	fixture.session.FinishSQL()
	require.Zero(t, fixture.connection.releases)
	fixture.session.Release()
	require.Equal(t, 1, fixture.connection.discards)
	require.Equal(t, 1, fixture.connection.releases)
	require.False(t, fixture.connection.cleanupCanceled)
	require.True(t, fixture.connection.cleanupBounded)

	outcome, err = fixture.session.CommitSQL(ctx)
	require.Equal(t, CommitUnknown, outcome)
	require.ErrorIs(t, err, failure, "cached completion remains authoritative after release")
}

// TestSQLSessionKnownRejectionDoesNotBecomeUncertain preserves the shared server classification.
func TestSQLSessionKnownRejectionDoesNotBecomeUncertain(t *testing.T) {
	var (
		ctx     = context.Background()
		failure = &pgconn.PgError{
			Code: sqlSessionTestRejectedCode,
		}
		fixture = newSQLSessionFixture(t, Config{})
	)
	fixture.connection.ExpectBegin()
	require.NoError(t, fixture.session.BeginSQL(ctx))

	fixture.connection.ExpectCommit().WillReturnError(failure)
	outcome, err := fixture.session.CommitSQL(ctx)
	require.Equal(t, CommitRejected, outcome)
	require.ErrorIs(t, err, failure)
	fixture.session.Release()
	require.Zero(t, fixture.connection.discards)
}

// TestSQLSessionBeginAndRollbackFailureDestroyLease excludes connections with unfinished state.
func TestSQLSessionBeginAndRollbackFailureDestroyLease(t *testing.T) {
	t.Run("begin", func(t *testing.T) {
		var (
			fixture = newSQLSessionFixture(t, Config{})
			failure = errors.New("begin failed")
		)
		fixture.connection.ExpectBegin().WillReturnError(failure)
		require.ErrorIs(t, fixture.session.BeginSQL(context.Background()), failure)
		require.ErrorIs(t, fixture.session.BeginSQL(context.Background()), ErrSQLSessionUncertain)
		fixture.session.Release()
		require.Equal(t, 1, fixture.connection.discards)
	})

	t.Run("rollback", func(t *testing.T) {
		fixture := newSQLSessionFixture(t, Config{})
		fixture.connection.ExpectBegin()
		require.NoError(t, fixture.session.BeginSQL(context.Background()))

		fixture.connection.ExpectRollback().WillReturnError(errors.New("rollback failed"))
		fixture.session.Release()
		require.Equal(t, 1, fixture.connection.discards)
	})
}

// TestSQLSessionIgnoredStatementFailureCannotCommit rejects suppressed SQL errors before COMMIT is sent.
func TestSQLSessionIgnoredStatementFailureCannotCommit(t *testing.T) {
	var (
		ctx     = context.Background()
		failure = errors.New("statement failed")
		fixture = newSQLSessionFixture(t, Config{})
	)
	fixture.connection.ExpectBegin()
	require.NoError(t, fixture.session.BeginSQL(ctx))
	fixture.connection.ExpectExec(sqlSessionTestGuardQuery).WillReturnError(failure)
	_, err := fixture.session.ExecSQL(ctx, sqlSessionTestGuardQuery)
	require.ErrorIs(t, err, failure)

	outcome, err := fixture.session.CommitSQL(ctx)
	require.Equal(t, CommitRejected, outcome)
	require.ErrorIs(t, err, failure)
	_, err = fixture.session.ExecSQL(ctx, sqlSessionTestGuardQuery)
	require.ErrorIs(t, err, ErrSQLSessionFinished)

	fixture.connection.ExpectRollback()
}

// sqlCommitCase documents expected completion classes for representative server and transport failures.
type sqlCommitCase struct {
	// name identifies the response category for subtest reporting.
	name string

	// failure supplies the actual COMMIT response, including nil success.
	failure error

	// expected is the factual completion class that callers must preserve.
	expected CommitOutcome
}

// TestClassifySQLCommitConservativeResponses keeps SQL session and native commit receipts aligned with write-aware fencing.
func TestClassifySQLCommitConservativeResponses(t *testing.T) {
	for _, test := range []sqlCommitCase{
		{
			name:     "success",
			expected: CommitSucceeded,
		},
		{
			name:     "rollback",
			failure:  pgx.ErrTxCommitRollback,
			expected: CommitRejected,
		},
		{
			name: "integrity",
			failure: &pgconn.PgError{
				Code: sqlSessionTestRejectedCode,
			},
			expected: CommitRejected,
		},
		{
			name: "invalid state",
			failure: &pgconn.PgError{
				Code: sqlSessionTestInvalidStateCode,
			},
			expected: CommitRejected,
		},
		{
			name: "explicit unknown",
			failure: &pgconn.PgError{
				Code: sqlStateUnknownCompletion,
			},
			expected: CommitUnknown,
		},
		{
			name: "fatal",
			failure: &pgconn.PgError{
				Code: sqlSessionTestFatalCode,
			},
			expected: CommitUnknown,
		},
		{
			name:     "canceled",
			failure:  context.Canceled,
			expected: CommitUnknown,
		},
		{
			name:     "already closed",
			failure:  pgx.ErrTxClosed,
			expected: CommitUnknown,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			require.Equal(t, test.expected, classifySQLCommit(test.failure))
		})
	}
}

// TestSQLSessionScanFailureCannotCommit preserves client-side decoding errors even without rows.Err checks.
func TestSQLSessionScanFailureCannotCommit(t *testing.T) {
	var (
		ctx     = context.Background()
		fixture = newSQLSessionFixture(t, Config{})
	)
	fixture.connection.ExpectBegin()
	require.NoError(t, fixture.session.BeginSQL(ctx))

	fixture.connection.ExpectQuery(sqlSessionTestGuardQuery).
		WillReturnRows(pgxmock.NewRows([]string{"value"}).AddRow("not-an-integer")).RowsWillBeClosed()
	rows, err := fixture.session.QuerySQL(ctx, sqlSessionTestGuardQuery)
	require.NoError(t, err)
	require.True(t, rows.Next())

	var number int
	scanErr := rows.Scan(&number)
	require.Error(t, scanErr)
	require.Empty(t, fixture.session.rows)

	outcome, err := fixture.session.CommitSQL(ctx)
	require.Equal(t, CommitRejected, outcome)
	require.ErrorIs(t, err, scanErr)
	fixture.connection.ExpectRollback()
}

// TestSQLSessionQueryFailureAndFinishedStates exercises the leased-session error contract without hidden SQL.
func TestSQLSessionQueryFailureAndFinishedStates(t *testing.T) {
	var (
		ctx     = context.Background()
		fixture = newSQLSessionFixture(t, Config{})
		failure = errors.New("query failed")
	)
	outcome, err := fixture.session.CommitSQL(ctx)
	require.Equal(t, CommitRejected, outcome)
	require.ErrorIs(t, err, ErrSQLTransactionRequired)

	fixture.connection.ExpectBegin()
	require.NoError(t, fixture.session.BeginSQL(ctx))
	fixture.connection.ExpectQuery(sqlSessionTestGuardQuery).WillReturnError(failure)
	rows, err := fixture.session.QuerySQL(ctx, sqlSessionTestGuardQuery)
	require.Nil(t, rows)
	require.ErrorIs(t, err, failure)

	outcome, err = fixture.session.CommitSQL(ctx)
	require.Equal(t, CommitRejected, outcome)
	require.ErrorIs(t, err, failure)
	fixture.connection.ExpectRollback()
	fixture.session.Release()

	_, err = fixture.session.QuerySQL(ctx, sqlSessionTestGuardQuery)
	require.ErrorIs(t, err, ErrSQLSessionReleased)
	require.ErrorIs(t, fixture.session.BeginSQL(ctx), ErrSQLSessionReleased)
}

// sqlSessionValueFailureRows simulates client decoding failure without a server row error.
type sqlSessionValueFailureRows struct {
	// Rows retains ordinary pgx row behavior around the injected decoder failure.
	pgx.Rows

	// failure supplies the client-side Values error that must prevent SQL commit.
	failure error
}

// Values fails before returning data so the session must retain the decoding error itself.
func (s sqlSessionValueFailureRows) Values() ([]any, error) {
	return nil, s.failure
}

// TestSQLSessionValuesFailureCannotCommit retains decoding failures independently of pgx.Rows.Err.
func TestSQLSessionValuesFailureCannotCommit(t *testing.T) {
	var (
		ctx             = context.Background()
		fixture         = newSQLSessionFixture(t, Config{})
		decodingFailure = errors.New("client decoder failed")
	)
	fixture.connection.ExpectBegin()
	require.NoError(t, fixture.session.BeginSQL(ctx))
	fixture.connection.ExpectQuery(sqlSessionTestGuardQuery).
		WillReturnRows(pgxmock.NewRows([]string{"value"}).AddRow(1)).RowsWillBeClosed()
	rows, err := fixture.session.QuerySQL(ctx, sqlSessionTestGuardQuery)
	require.NoError(t, err)

	tracked := rows.(*sqlSessionRows)
	tracked.Rows = sqlSessionValueFailureRows{
		Rows:    tracked.Rows,
		failure: decodingFailure,
	}
	require.True(t, rows.Next())
	values, err := rows.Values()
	require.Nil(t, values)
	require.ErrorIs(t, err, decodingFailure)
	require.ErrorIs(t, rows.Err(), decodingFailure)

	outcome, err := fixture.session.CommitSQL(ctx)
	require.Equal(t, CommitRejected, outcome)
	require.ErrorIs(t, err, decodingFailure)
	fixture.connection.ExpectRollback()
}

// TestSQLSessionFinishedWithoutCommitRemainsRejected never invents SQL success after cleanup or release.
func TestSQLSessionFinishedWithoutCommitRemainsRejected(t *testing.T) {
	var (
		ctx     = context.Background()
		fixture = newSQLSessionFixture(t, Config{})
	)
	fixture.session.FinishSQL()
	outcome, err := fixture.session.CommitSQL(ctx)
	require.Equal(t, CommitRejected, outcome)
	require.ErrorIs(t, err, ErrSQLSessionFinished)

	fixture.session.Release()
	fixture.session.FinishSQL()
	outcome, err = fixture.session.CommitSQL(ctx)
	require.Equal(t, CommitRejected, outcome)
	require.ErrorIs(t, err, ErrSQLSessionReleased)
	require.Equal(t, 1, fixture.connection.releases)
}

// TestSQLSessionAlreadyClosedRollbackDoesNotDestroyHealthyLease accepts idempotent pgx transaction cleanup.
func TestSQLSessionAlreadyClosedRollbackDoesNotDestroyHealthyLease(t *testing.T) {
	fixture := newSQLSessionFixture(t, Config{})
	fixture.connection.ExpectBegin()
	require.NoError(t, fixture.session.BeginSQL(context.Background()))
	fixture.connection.ExpectRollback().WillReturnError(pgx.ErrTxClosed)
	fixture.session.Release()
	require.Zero(t, fixture.connection.discards)
}

// sqlSessionStalledRows models a server stream blocked until its transport is interrupted.
type sqlSessionStalledRows struct {
	// Rows retains normal result decoding and expected close accounting.
	pgx.Rows

	// transport is an in-memory connection whose reads obey real network deadlines.
	transport net.Conn

	// failure records the transport error observed while draining the stream.
	failure error
}

// Close waits for data that the peer never sends, then completes ordinary row cleanup.
func (s *sqlSessionStalledRows) Close() {
	var data [1]byte
	_, s.failure = s.transport.Read(data[:])
	s.Rows.Close()
}

// Err exposes the stalled read's eventual transport failure.
func (s *sqlSessionStalledRows) Err() error {
	return errors.Join(s.failure, s.Rows.Err())
}

const (
	// sqlSessionTestDrainSlack bounds the watchdog that prevents broken cleanup from hanging tests.
	sqlSessionTestDrainSlack = time.Second

	// sqlSessionTestCommitDrainTimeout bounds the commit cancellation regression independently of cleanup defaults.
	sqlSessionTestCommitDrainTimeout = 30 * time.Millisecond
)

// stallSQLSessionRows installs a realistic blocked transport without opening a database connection.
func stallSQLSessionRows(t *testing.T, fixture sqlSessionFixture) {
	t.Helper()

	client, server := net.Pipe()
	t.Cleanup(func() {
		_ = client.Close()
		_ = server.Close()
	})
	fixture.connection.onInterrupt = func() {
		_ = client.SetReadDeadline(time.Now())
	}

	// A broken implementation eventually unblocks, so a regression fails rather
	// than leaving a goroutine or the full test suite hanging indefinitely.
	watchdog := time.AfterFunc(sqlSessionCleanupTimeout+sqlSessionTestDrainSlack, func() {
		_ = client.SetReadDeadline(time.Now())
	})
	t.Cleanup(func() { watchdog.Stop() })

	fixture.connection.ExpectQuery(sqlSessionTestGuardQuery).
		WillReturnRows(pgxmock.NewRows([]string{"value"}).AddRow(1)).RowsWillBeClosed()
	rows, err := fixture.session.QuerySQL(context.Background(), sqlSessionTestGuardQuery)
	require.NoError(t, err)

	tracked := rows.(*sqlSessionRows)
	tracked.Rows = &sqlSessionStalledRows{
		Rows:      tracked.Rows,
		transport: client,
	}
}

// TestSQLSessionCleanupIncludesStalledDrain bounds both public cleanup paths and preserves lease ordering.
func TestSQLSessionCleanupIncludesStalledDrain(t *testing.T) {
	for _, release := range []bool{false, true} {
		name := "finish"
		if release {
			name = "release"
		}

		t.Run(name, func(t *testing.T) {
			fixture := newSQLSessionFixture(t, Config{})
			fixture.connection.ExpectBegin()
			require.NoError(t, fixture.session.BeginSQL(context.Background()))
			stallSQLSessionRows(t, fixture)

			started := time.Now()
			if release {
				fixture.session.Release()
			} else {
				fixture.session.FinishSQL()
			}

			require.Less(t, time.Since(started), sqlSessionCleanupTimeout+sqlSessionTestDrainSlack)
			require.Equal(t, 1, fixture.connection.interrupts)
			require.ErrorIs(t, fixture.connection.queryContext.Err(), context.Canceled)
			require.True(t, fixture.session.discardConnection)
			if !release {
				require.Zero(t, fixture.connection.releases)
				fixture.session.Release()
			}

			require.Equal(t, 1, fixture.connection.discards)
			require.Equal(t, 1, fixture.connection.releases)
		})
	}
}

// TestSQLSessionCommitDeadlineIncludesStalledDrain rejects completion before COMMIT when rows cannot drain in time.
func TestSQLSessionCommitDeadlineIncludesStalledDrain(t *testing.T) {
	fixture := newSQLSessionFixture(t, Config{})
	fixture.connection.ExpectBegin()
	require.NoError(t, fixture.session.BeginSQL(context.Background()))
	stallSQLSessionRows(t, fixture)

	ctx, cancel := context.WithTimeout(context.Background(), sqlSessionTestCommitDrainTimeout)
	defer cancel()

	started := time.Now()
	outcome, err := fixture.session.CommitSQL(ctx)
	require.Equal(t, CommitRejected, outcome)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Less(t, time.Since(started), sqlSessionCleanupTimeout)
	require.Equal(t, 1, fixture.connection.interrupts)
	require.ErrorIs(t, fixture.connection.queryContext.Err(), context.Canceled)

	repeatedOutcome, repeatedErr := fixture.session.CommitSQL(context.Background())
	require.Equal(t, outcome, repeatedOutcome)
	require.ErrorIs(t, repeatedErr, context.DeadlineExceeded)
	fixture.session.Release()
	require.Equal(t, 1, fixture.connection.discards)
}
