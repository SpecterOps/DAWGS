//go:build manual_integration

package pg_test

import (
	"context"
	"errors"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/specterops/dawgs/drivers/pg"
	"github.com/specterops/dawgs/graph"
	"github.com/specterops/dawgs/integration"
	"github.com/stretchr/testify/require"
)

const (
	// sqlSessionIntegrationStalledQuery flushes early rows before blocking the remaining stream on the server.
	sqlSessionIntegrationStalledQuery = "select n, case when n = 8192 then pg_sleep(10)::text else 'ready' end from generate_series(1, 8192) n"

	// sqlSessionIntegrationCommitDeadline expires well before the stalled query can finish naturally.
	sqlSessionIntegrationCommitDeadline = 30 * time.Millisecond

	// sqlSessionIntegrationDrainLimit tolerates scheduling overhead while excluding the server's ten-second stall.
	sqlSessionIntegrationDrainLimit = 3 * time.Second

	// sqlSessionIntegrationPostgresScheme selects a PostgreSQL backend connection.
	sqlSessionIntegrationPostgresScheme = "postgres"

	// sqlSessionIntegrationPostgresqlScheme accepts the expanded PostgreSQL URI scheme.
	sqlSessionIntegrationPostgresqlScheme = "postgresql"

	// sqlSessionIntegrationSearchPath prevents replacement connections from reaching application catalogs.
	sqlSessionIntegrationSearchPath = "pg_temp, pg_catalog"

	// sqlSessionIntegrationTimeout bounds the driver-scoped live SQL scenarios.
	sqlSessionIntegrationTimeout = 30 * time.Second

	// sqlSessionIntegrationCreateQuery creates only connection-local disposable state.
	sqlSessionIntegrationCreateQuery = "create temp table dawgs_sql_session_values(value integer)"

	// sqlSessionIntegrationInsertQuery writes a value inside the caller's SQL unit.
	sqlSessionIntegrationInsertQuery = "insert into dawgs_sql_session_values(value) values ($1)"

	// sqlSessionIntegrationCountQuery observes whether the preceding SQL unit committed.
	sqlSessionIntegrationCountQuery = "select count(*) from dawgs_sql_session_values"

	// sqlSessionIntegrationBackendQuery identifies the physical connection serving the query.
	sqlSessionIntegrationBackendQuery = "select pg_backend_pid()"

	// sqlSessionIntegrationGuardQuery acquires a session lock independent of SQL transaction completion.
	sqlSessionIntegrationGuardQuery = "select pg_advisory_lock($1, $2)"

	// sqlSessionIntegrationUnlockQuery proves the original session still owns its guard after rollback.
	sqlSessionIntegrationUnlockQuery = "select pg_advisory_unlock($1, $2)"

	// sqlSessionIntegrationGuardNamespace isolates these tests from graph ownership guards.
	sqlSessionIntegrationGuardNamespace int32 = 1145132889

	// sqlSessionIntegrationGuardKey identifies the test session's advisory lock.
	sqlSessionIntegrationGuardKey int32 = 1
)

// sqlSessionIntegrationFixture owns one live session and a single-connection test pool.
type sqlSessionIntegrationFixture struct {
	// context bounds SQL work independently of connection cleanup deadlines.
	context context.Context

	// session is acquired through the public community SQL lifecycle API.
	session pg.SQLSession

	// pool exposes acquired-connection accounting while SQL and guard cleanup run.
	pool *pgxpool.Pool
}

// newSQLSessionIntegrationFixture selects only PostgreSQL and registers ordered resource cleanup.
func newSQLSessionIntegrationFixture(t *testing.T) sqlSessionIntegrationFixture {
	t.Helper()

	return newSQLSessionIntegrationFixtureWithConfig(t, pg.Config{
		Options: pgx.TxOptions{
			IsoLevel:   pgx.RepeatableRead,
			AccessMode: pgx.ReadWrite,
		},
		QueryExecMode: pgx.QueryExecModeExec,
	})
}

// newSQLSessionIntegrationFixtureWithConfig preserves explicit caller options on one live lease.
func newSQLSessionIntegrationFixtureWithConfig(t *testing.T, config pg.Config, tracers ...pgx.QueryTracer) sqlSessionIntegrationFixture {
	t.Helper()

	connectionString := os.Getenv(integration.ConnectionStringEnv)
	if connectionString == "" {
		t.Skip("CONNECTION_STRING is not set")
	}

	parsed, err := url.Parse(connectionString)
	require.NoError(t, err)
	normalizedScheme := strings.ToLower(parsed.Scheme)
	if normalizedScheme != sqlSessionIntegrationPostgresScheme && normalizedScheme != sqlSessionIntegrationPostgresqlScheme {
		t.Skip("SQL session tests require the PostgreSQL backend")
	}

	ctx, cancel := context.WithTimeout(context.Background(), sqlSessionIntegrationTimeout)
	t.Cleanup(cancel)

	poolConfig, err := pgxpool.ParseConfig(connectionString)
	require.NoError(t, err)
	poolConfig.MinConns = sqlSessionPublicMinConnections
	poolConfig.MaxConns = sqlSessionPublicMaxConnections
	poolConfig.ConnConfig.RuntimeParams["search_path"] = sqlSessionIntegrationSearchPath
	if len(tracers) > 0 {
		poolConfig.ConnConfig.Tracer = tracers[0]
	}

	pool, err := pgxpool.NewWithConfig(ctx, poolConfig)
	require.NoError(t, err)
	t.Cleanup(pool.Close)

	session, err := pg.AcquireSQLSession(ctx, pool, config)
	require.NoError(t, err)
	t.Cleanup(session.Release)

	return sqlSessionIntegrationFixture{
		context: ctx,
		session: session,
		pool:    pool,
	}
}

// TestSQLSessionPostgresRollbackRetainsGuard checks real rollback, row draining, and session-affine cleanup.
func TestSQLSessionPostgresRollbackRetainsGuard(t *testing.T) {
	fixture := newSQLSessionIntegrationFixture(t)
	_, err := fixture.session.ExecSQL(fixture.context, sqlSessionIntegrationCreateQuery)
	require.NoError(t, err)
	_, err = fixture.session.ExecSQL(fixture.context, metadataIntegrationCreateCatalogQuery)
	require.NoError(t, err)
	_, err = fixture.session.ExecSQL(fixture.context, sqlSessionIntegrationGuardQuery,
		sqlSessionIntegrationGuardNamespace, sqlSessionIntegrationGuardKey)
	require.NoError(t, err)
	require.NoError(t, fixture.session.BeginSQL(fixture.context))
	manager := pg.NewSchemaManager(fixture.pool, 0)
	metadata, err := manager.BindMetadata(fixture.context, fixture.session, &metadataExternalMutation{})
	require.NoError(t, err)
	ids, err := metadata.AssertKinds(fixture.context, graph.Kinds{graph.StringKind("Private")})
	require.NoError(t, err)

	_, err = fixture.session.ExecSQL(fixture.context, sqlSessionIntegrationInsertQuery, 7)
	require.NoError(t, err)
	_, err = fixture.session.QuerySQL(fixture.context, sqlSessionIntegrationCountQuery)
	require.NoError(t, err, "FinishSQL must close this outstanding stream before rollback")

	fixture.session.FinishSQL()
	require.ErrorIs(t, metadata.BeforeQuery(), pg.ErrMetadataFinished)
	require.NotContains(t, manager.GetKindIDsByKind(), ids[0])
	require.Equal(t, int32(sqlSessionPublicMaxConnections), fixture.pool.Stat().AcquiredConns())

	unlockRows, err := fixture.session.QuerySQL(fixture.context, sqlSessionIntegrationUnlockQuery,
		sqlSessionIntegrationGuardNamespace, sqlSessionIntegrationGuardKey)
	require.NoError(t, err)
	require.True(t, unlockRows.Next())

	var unlocked bool
	require.NoError(t, unlockRows.Scan(&unlocked))
	require.True(t, unlocked)
	unlockRows.Close()

	countRows, err := fixture.session.QuerySQL(fixture.context, sqlSessionIntegrationCountQuery)
	require.NoError(t, err)
	require.True(t, countRows.Next())

	var count int64
	require.NoError(t, countRows.Scan(&count))
	require.Zero(t, count, "FinishSQL must roll back the inserted temporary row")
	countRows.Close()

	fixture.session.Release()
	require.Zero(t, fixture.pool.Stat().AcquiredConns())
}

// TestSQLSessionPostgresCommitPersistsUnit checks commit while the physical session remains available.
func TestSQLSessionPostgresCommitPersistsUnit(t *testing.T) {
	fixture := newSQLSessionIntegrationFixture(t)
	_, err := fixture.session.ExecSQL(fixture.context, sqlSessionIntegrationCreateQuery)
	require.NoError(t, err)
	require.NoError(t, fixture.session.BeginSQL(fixture.context))
	_, err = fixture.session.ExecSQL(fixture.context, sqlSessionIntegrationInsertQuery, 7)
	require.NoError(t, err)

	outcome, err := fixture.session.CommitSQL(fixture.context)
	require.NoError(t, err)
	require.Equal(t, pg.CommitSucceeded, outcome)
	outcome, err = fixture.session.CommitSQL(fixture.context)
	require.NoError(t, err)
	require.Equal(t, pg.CommitSucceeded, outcome)

	rows, err := fixture.session.QuerySQL(fixture.context, sqlSessionIntegrationCountQuery)
	require.NoError(t, err)
	require.True(t, rows.Next())

	var count int64
	require.NoError(t, rows.Scan(&count))
	require.Equal(t, int64(1), count)
	rows.Close()
}

// TestSQLSessionPostgresCommitDeadlineInterruptsDrain verifies actual pgx I/O is canceled before SQL COMMIT is sent.
func TestSQLSessionPostgresCommitDeadlineInterruptsDrain(t *testing.T) {
	fixture := newSQLSessionIntegrationFixture(t)
	backendRows, err := fixture.session.QuerySQL(fixture.context, sqlSessionIntegrationBackendQuery)
	require.NoError(t, err)
	require.True(t, backendRows.Next())

	var originalBackend int32
	require.NoError(t, backendRows.Scan(&originalBackend))
	backendRows.Close()
	_, err = fixture.session.ExecSQL(fixture.context, metadataIntegrationCreateCatalogQuery)
	require.NoError(t, err)

	require.NoError(t, fixture.session.BeginSQL(fixture.context))
	manager := pg.NewSchemaManager(fixture.pool, 0)
	metadata, err := manager.BindMetadata(fixture.context, fixture.session, &metadataExternalMutation{})
	require.NoError(t, err)
	ids, err := metadata.AssertKinds(fixture.context, graph.Kinds{graph.StringKind("Private")})
	require.NoError(t, err)

	rows, err := fixture.session.QuerySQL(fixture.context, sqlSessionIntegrationStalledQuery)
	require.NoError(t, err)
	require.True(t, rows.Next(), "the stream must return an early row before stalling")

	commitContext, cancel := context.WithTimeout(fixture.context, sqlSessionIntegrationCommitDeadline)
	defer cancel()

	started := time.Now()
	outcome, err := fixture.session.CommitSQL(commitContext)
	require.Equal(t, pg.CommitRejected, outcome)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Less(t, time.Since(started), sqlSessionIntegrationDrainLimit)
	require.Error(t, rows.Err())
	require.ErrorIs(t, metadata.BeforeQuery(), pg.ErrMetadataFinished)
	require.NotContains(t, manager.GetKindIDsByKind(), ids[0])

	fixture.session.Release()

	// pgx destroys unusable pool resources asynchronously. Acquiring from this
	// single-connection pool waits for that retirement and proves capacity returns.
	replacement, err := fixture.pool.Acquire(fixture.context)
	require.NoError(t, err)
	t.Cleanup(replacement.Release)

	var replacementBackend int32
	require.NoError(t, replacement.QueryRow(fixture.context, sqlSessionIntegrationBackendQuery).Scan(&replacementBackend))
	require.NotEqual(t, originalBackend, replacementBackend, "the interrupted connection must never be reused")

	replacement.Release()
	require.Zero(t, fixture.pool.Stat().AcquiredConns())
}

// TestSQLSessionPostgresQueryModes observes the actual PostgreSQL result format.
func TestSQLSessionPostgresQueryModes(t *testing.T) {
	t.Run("pool default", func(t *testing.T) {
		fixture := newSQLSessionIntegrationFixtureWithConfig(t, pg.Config{})
		_, err := fixture.session.ExecSQL(fixture.context, "select $1::int4", int32(42))
		require.NoError(t, err)
		rows, err := fixture.session.QuerySQL(fixture.context, "select 42::int4")
		require.NoError(t, err)
		defer rows.Close()
		value, err := pgx.CollectExactlyOneRow(rows, pgx.RowTo[int32])
		require.NoError(t, err)
		require.Equal(t, int32(42), value)
	})
	t.Run("binary override", func(t *testing.T) {
		fixture := newSQLSessionIntegrationFixtureWithConfig(t, pg.Config{QueryExecMode: pgx.QueryExecModeExec})
		binary := pgx.QueryResultFormatsByOID{pgtype.Int4OID: pgx.BinaryFormatCode}
		_, err := fixture.session.QuerySQL(fixture.context, "select 42::int4", binary)
		require.ErrorContains(t, err, "does not support binary result formats")

		rows, err := fixture.session.QuerySQL(fixture.context, "select 42::int4", pgx.QueryExecModeDescribeExec, binary)
		require.NoError(t, err)
		defer rows.Close()
		require.True(t, rows.Next(), "%v", rows.Err())
		require.EqualValues(t, pgx.BinaryFormatCode, rows.FieldDescriptions()[0].Format)
		require.Equal(t, []byte{0, 0, 0, 42}, rows.RawValues()[0])
	})
}

type sqlSessionFailingDecodeCodec struct {
	pgtype.Int4Codec
	err error
}

func (s sqlSessionFailingDecodeCodec) DecodeValue(*pgtype.Map, uint32, int16, []byte) (any, error) {
	return nil, s.err
}

type sqlSessionDecodeTracer struct {
	decodeErr error
}

func (s sqlSessionDecodeTracer) TraceQueryStart(ctx context.Context, conn *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	if data.SQL == sqlSessionIntegrationStalledQuery && s.decodeErr != nil {
		conn.TypeMap().RegisterType(&pgtype.Type{
			Name: "int4", OID: pgtype.Int4OID, Codec: sqlSessionFailingDecodeCodec{err: s.decodeErr},
		})
	}
	return ctx
}

func (sqlSessionDecodeTracer) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

// TestSQLSessionPostgresDecodeFailureInterruptsDrain verifies the client-side
// error is retained while a live server stream is interrupted.
func TestSQLSessionPostgresDecodeFailureInterruptsDrain(t *testing.T) {
	for _, operation := range []string{"Scan", "Values"} {
		t.Run(operation, func(t *testing.T) {
			tracer := sqlSessionDecodeTracer{}
			if operation == "Values" {
				tracer.decodeErr = errors.New("test int4 codec could not decode")
			}
			fixture := newSQLSessionIntegrationFixtureWithConfig(t, pg.Config{QueryExecMode: pgx.QueryExecModeExec}, tracer)
			require.NoError(t, fixture.session.BeginSQL(fixture.context))
			rows, err := fixture.session.QuerySQL(fixture.context, sqlSessionIntegrationStalledQuery)
			require.NoError(t, err)
			require.True(t, rows.Next(), "the stream must return an early row before stalling")

			started := time.Now()
			if operation == "Scan" {
				var number int32
				err = rows.Scan(&number)
				require.ErrorContains(t, err, "number of destinations")
			} else {
				_, err = rows.Values()
				require.ErrorIs(t, err, tracer.decodeErr)
			}
			require.Less(t, time.Since(started), sqlSessionIntegrationDrainLimit)
			require.ErrorIs(t, rows.Err(), err)

			outcome, commitErr := fixture.session.CommitSQL(fixture.context)
			require.Equal(t, pg.CommitRejected, outcome)
			require.ErrorIs(t, commitErr, err)
		})
	}
}
