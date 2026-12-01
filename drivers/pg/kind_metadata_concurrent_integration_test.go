//go:build manual_integration

package pg_test

import (
	"context"
	_ "embed"
	"fmt"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/specterops/dawgs/cypher/models/pgsql"
	"github.com/specterops/dawgs/drivers/pg"
	"github.com/specterops/dawgs/graph"
	"github.com/stretchr/testify/require"
)

const (
	// concurrentMetadataSchemaPrefix isolates persistent catalogs from other integration suites.
	concurrentMetadataSchemaPrefix = "dawgs_ep1_metadata_"

	// concurrentMetadataCreateSchemaQuery creates a catalog under a quoted fixture identifier.
	concurrentMetadataCreateSchemaQuery = "create schema %s"

	// concurrentMetadataDropSchemaQuery removes the fixture catalog and its tables.
	concurrentMetadataDropSchemaQuery = "drop schema %s cascade"

	// concurrentMetadataConnections permits two active units and one independent observer.
	concurrentMetadataConnections int32 = 3

	// concurrentMetadataLockQuery observes a real server wait without accessing graph data.
	concurrentMetadataLockQuery = "select exists(select 1 from pg_locks where pid = $1 and not granted)"

	// concurrentMetadataPollInterval yields between observations of server-side contention.
	concurrentMetadataPollInterval = 5 * time.Millisecond

	// concurrentMetadataDeleteQuery removes only the isolated fixture's committed mapping.
	concurrentMetadataDeleteQuery = "delete from kind where name = $1"

	// concurrentMetadataCountQuery verifies that competing inserts produced one catalog row.
	concurrentMetadataCountQuery = "select count(*) from kind where name = $1"
)

// concurrentMetadataSchema creates a shared test catalog within its isolated schema.
//
//go:embed testdata/kind_metadata_concurrent.sql
var concurrentMetadataSchema string

// concurrentMetadataFixture owns a real shared catalog and its public metadata manager.
type concurrentMetadataFixture struct {
	// ctx bounds SQL and synchronization independently of cleanup.
	ctx context.Context

	// pool gives every session the same isolated schema and no public fallback.
	pool *pgxpool.Pool

	// manager shares committed metadata with native and supplied-session consumers.
	manager *pg.SchemaManager
}

// newConcurrentMetadataFixture creates a unique schema and removes it after all leases return.
// These persistent-catalog tests are separate from the session-local scoped suite.
func newConcurrentMetadataFixture(t *testing.T) concurrentMetadataFixture {
	t.Helper()

	base := newSQLSessionIntegrationFixture(t)
	schema := pgx.Identifier{fmt.Sprintf("%s%d", concurrentMetadataSchemaPrefix, time.Now().UnixNano())}.Sanitize()
	_, err := base.session.ExecSQL(base.context, fmt.Sprintf(concurrentMetadataCreateSchemaQuery, schema))
	require.NoError(t, err)
	base.session.Release()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), sqlSessionIntegrationTimeout)
		defer cancel()
		_, err := base.pool.Exec(ctx, fmt.Sprintf(concurrentMetadataDropSchemaQuery, schema))
		require.NoError(t, err)
	})

	config := base.pool.Config()
	config.MaxConns = concurrentMetadataConnections
	config.ConnConfig.RuntimeParams["search_path"] = schema + ", pg_catalog"
	pool, err := pgxpool.NewWithConfig(base.context, config)
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	_, err = pool.Exec(base.context, concurrentMetadataSchema)
	require.NoError(t, err)
	manager := pg.NewSchemaManagerWithTranslationCache(pool, 0, sqlConsumerCacheEntries)
	require.NoError(t, manager.Fetch(base.context))
	return concurrentMetadataFixture{
		ctx:     base.context,
		pool:    pool,
		manager: manager,
	}
}

// open acquires an actual community session and registers lease return for every exit.
func (s concurrentMetadataFixture) open(t *testing.T, isolation pgx.TxIsoLevel) pg.SQLSession {
	t.Helper()

	session, err := pg.AcquireSQLSession(s.ctx, s.pool, pg.Config{
		Options: pgx.TxOptions{
			IsoLevel:   isolation,
			AccessMode: pgx.ReadWrite,
		},
		QueryExecMode: pgx.QueryExecModeExec,
	})
	require.NoError(t, err)
	t.Cleanup(session.Release)
	return session
}

// TestSessionMetadataConcurrentPostgresRegistration forces two actual catalog writers to contend on one kind.
func TestSessionMetadataConcurrentPostgresRegistration(t *testing.T) {
	fixture := newConcurrentMetadataFixture(t)
	first := fixture.open(t, pgx.ReadCommitted)
	second := fixture.open(t, pgx.ReadCommitted)
	rows, err := second.QuerySQL(fixture.ctx, sqlSessionIntegrationBackendQuery)
	require.NoError(t, err)
	require.True(t, rows.Next())
	var secondPID int32
	require.NoError(t, rows.Scan(&secondPID))
	rows.Close()
	require.NoError(t, rows.Err())
	require.NoError(t, first.BeginSQL(fixture.ctx))
	require.NoError(t, second.BeginSQL(fixture.ctx))
	firstMetadata, err := fixture.manager.BindMetadata(fixture.ctx, first, &metadataExternalMutation{})
	require.NoError(t, err)
	secondMetadata, err := fixture.manager.BindMetadata(fixture.ctx, second, &metadataExternalMutation{})
	require.NoError(t, err)
	kinds := graph.Kinds{graph.StringKind("Contended")}
	firstIDs, err := firstMetadata.AssertKinds(fixture.ctx, kinds)
	require.NoError(t, err)
	require.NotContains(t, fixture.manager.GetKindIDsByKind(), firstIDs[0])

	ctx, cancel := context.WithCancel(fixture.ctx)
	done := make(chan error, 1)
	finished := make(chan struct{})
	go func() {
		defer close(finished)
		if ids, err := secondMetadata.AssertKinds(ctx, kinds); err != nil {
			done <- err
		} else if len(ids) != 1 || ids[0] != firstIDs[0] {
			done <- fmt.Errorf("competing registration returned %v, expected %v", ids, firstIDs)
		} else if outcome, err := second.CommitSQL(ctx); err != nil {
			done <- err
		} else if outcome != pg.CommitSucceeded {
			done <- fmt.Errorf("competing registration completion: %d", outcome)
		} else {
			done <- nil
		}
	}()
	t.Cleanup(func() {
		cancel()
		<-finished
	})
	require.Eventually(t, func() bool {
		var waiting bool
		return fixture.pool.QueryRow(fixture.ctx, concurrentMetadataLockQuery, secondPID).Scan(&waiting) == nil && waiting
	}, sqlSessionIntegrationDrainLimit, concurrentMetadataPollInterval, "the second insert must wait on the first uncommitted registration")
	outcome, err := first.CommitSQL(fixture.ctx)
	require.NoError(t, err)
	require.Equal(t, pg.CommitSucceeded, outcome)
	require.NoError(t, <-done)
	require.Equal(t, kinds[0], fixture.manager.GetKindIDsByKind()[firstIDs[0]])
	var count int64
	require.NoError(t, fixture.pool.QueryRow(fixture.ctx, concurrentMetadataCountQuery, kinds[0].String()).Scan(&count))
	require.EqualValues(t, 1, count)
}

// TestSessionMetadataConcurrentPostgresAdoption compares real committed changes with active READ COMMITTED and stable views.
func TestSessionMetadataConcurrentPostgresAdoption(t *testing.T) {
	for _, isolation := range []pgx.TxIsoLevel{pgx.ReadCommitted, pgx.RepeatableRead, pgx.Serializable} {
		t.Run(string(isolation), func(t *testing.T) {
			fixture := newConcurrentMetadataFixture(t)
			session := fixture.open(t, isolation)
			require.NoError(t, session.BeginSQL(fixture.ctx))
			metadata, err := fixture.manager.BindMetadata(fixture.ctx, session, nil)
			require.NoError(t, err)
			rows, err := session.QuerySQL(fixture.ctx, concurrentMetadataCountQuery, "Known")
			require.NoError(t, err)
			require.True(t, rows.Next())
			var count int64
			require.NoError(t, rows.Scan(&count))
			require.EqualValues(t, 1, count)
			rows.Close()
			require.NoError(t, rows.Err())

			fresh := graph.StringKind("ConcurrentCommitted")
			ids, err := fixture.manager.AssertKinds(fixture.ctx, graph.Kinds{fresh})
			require.NoError(t, err, "native registration commits on a different connection while the supplied snapshot remains active")
			require.NoError(t, metadata.BeforeQuery())
			mapped, err := metadata.MapKinds(fixture.ctx, graph.Kinds{fresh})
			require.NoError(t, err, "compatible additions share kind IDs within the same epoch even when SQL visibility is stable")
			require.Equal(t, ids, mapped)
			rows, err = session.QuerySQL(fixture.ctx, concurrentMetadataCountQuery, fresh.String())
			require.NoError(t, err)
			require.True(t, rows.Next())
			require.NoError(t, rows.Scan(&count))
			rows.Close()
			require.NoError(t, rows.Err())
			require.Equal(t, isolation == pgx.ReadCommitted, count == 1, "sharing a kind ID must not change PostgreSQL snapshot visibility")

			_, err = fixture.pool.Exec(fixture.ctx, concurrentMetadataDeleteQuery, "Known")
			require.NoError(t, err)
			require.NoError(t, fixture.manager.Fetch(fixture.ctx), "native fetch fences the removed mapping while the reader retains its SQL view")
			require.NoError(t, metadata.BeforeQuery())
			known, err := metadata.MapKinds(fixture.ctx, graph.Kinds{graph.StringKind("Known")})
			if isolation == pgx.ReadCommitted {
				var missing *pgsql.MissingKindsError
				require.ErrorAs(t, err, &missing)
			} else {
				require.NoError(t, err)
				require.Equal(t, []int16{1}, known)
				decoded, err := metadata.MapKindID(fixture.ctx, 1)
				require.NoError(t, err)
				require.Equal(t, graph.StringKind("Known"), decoded)
				_, err = metadata.MapKinds(fixture.ctx, graph.Kinds{fresh})
				var missing *pgsql.MissingKindsError
				require.ErrorAs(t, err, &missing, "a new epoch reconciles through the stable SQL catalog")
			}
			outcome, err := session.CommitSQL(fixture.ctx)
			require.NoError(t, err)
			require.Equal(t, pg.CommitSucceeded, outcome)
			require.NotContains(t, fixture.manager.GetKindIDsByKind(), int16(1), "an older stable catalog must not republish a deleted mapping")
			require.Equal(t, fresh, fixture.manager.GetKindIDsByKind()[ids[0]])
		})
	}
}
