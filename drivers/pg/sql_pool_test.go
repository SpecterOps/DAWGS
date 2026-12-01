package pg

import (
	"context"
	"errors"
	"sync"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/pashagolub/pgxmock/v6"
	"github.com/specterops/dawgs/graph"
	"github.com/stretchr/testify/require"
)

const (
	// sqlPoolTestCacheEntries bounds the shared fixture's per-connection translation state.
	sqlPoolTestCacheEntries = 4

	// sqlPoolTestMaxConnections exposes hidden nested leases in pool ownership tests.
	sqlPoolTestMaxConnections int32 = 1

	// sqlPoolTestSignalCapacity permits each concurrent control result to finish independently.
	sqlPoolTestSignalCapacity = 1

	// sqlPoolTestBindingRaces exercises both orderings of binding and native close.
	sqlPoolTestBindingRaces = 16

	// sqlPoolTestKindID identifies the committed catalog loaded through a supplied lease.
	sqlPoolTestKindID int16 = 17

	// sqlPoolTestKind names the isolated catalog fixture's sole committed mapping.
	sqlPoolTestKind = "SQLPoolKind"

	// sqlPoolTestCatalogQuery matches the canonical catalog SQL under the session's exact matcher.
	sqlPoolTestCatalogQuery = "select id, name from kind;"
)

// sqlPoolFixture retains cold pool services without establishing physical connections.
type sqlPoolFixture struct {
	// pool supplies the actual pgx pool and its ordinary configured callbacks.
	pool *pgxpool.Pool

	// runtime owns the actual shared cache provider and lifecycle bookkeeping.
	runtime *poolRuntime

	// manager starts with the same shared metadata implementation used by a native driver.
	manager *SchemaManager
}

// newSQLPoolFixture prepares a managed pool whose zero minimum needs no database.
func newSQLPoolFixture(t *testing.T) sqlPoolFixture {
	t.Helper()

	pool, err := NewPoolWithRuntimeConfig(t.Context(), testPoolConfig(t), RuntimeConfig{
		TranslationCacheEntries: sqlPoolTestCacheEntries,
		Pool: &PoolConfig{
			MaxConnections: sqlPoolTestMaxConnections,
		},
	})
	require.NoError(t, err)

	var (
		owner   = poolRuntimeFor(pool)
		manager = NewSchemaManager(pool, 0)
	)
	t.Cleanup(owner.close)
	t.Cleanup(manager.Close)

	return sqlPoolFixture{
		pool:    pool,
		runtime: owner,
		manager: manager,
	}
}

// TestBindSQLPoolValidatesConfiguration rejects foreign, unconfigured and feature-attached domains.
func TestBindSQLPoolValidatesConfiguration(t *testing.T) {
	var (
		fixture = newSQLPoolFixture(t)
		other   = newSQLPoolFixture(t)
	)

	services, err := BindSQLPool(nil, fixture.manager)
	require.ErrorIs(t, err, ErrSQLPoolConfiguration)
	require.Nil(t, services)

	services, err = BindSQLPool(fixture.pool, nil)
	require.ErrorIs(t, err, ErrSQLPoolConfiguration)
	require.Nil(t, services)

	services, err = BindSQLPool(fixture.pool, other.manager)
	require.ErrorIs(t, err, ErrSQLPoolConfiguration)
	require.Nil(t, services)

	unmanaged, err := pgxpool.NewWithConfig(t.Context(), testPoolConfig(t))
	require.NoError(t, err)
	t.Cleanup(unmanaged.Close)

	manager := NewSchemaManager(unmanaged, 0)
	t.Cleanup(manager.Close)
	services, err = BindSQLPool(unmanaged, manager)
	require.ErrorIs(t, err, ErrSQLPoolConfiguration)
	require.Nil(t, services)

	fixture.manager.translationCacheProvider = other.runtime.provider
	services, err = BindSQLPool(fixture.pool, fixture.manager)
	require.ErrorIs(t, err, ErrSQLPoolConfiguration)
	require.Nil(t, services)
	fixture.manager.translationCacheProvider = nil

	fixture.runtime.closed.Store(true)
	services, err = BindSQLPool(fixture.pool, fixture.manager)
	require.ErrorIs(t, err, ErrSQLPoolClosed)
	require.Nil(t, services)
}

// TestSQLPoolExcludesNativeExecution prevents metadata, mutations, maintenance and teardown bypasses.
func TestSQLPoolExcludesNativeExecution(t *testing.T) {
	fixture := newSQLPoolFixture(t)
	services, err := BindSQLPool(fixture.pool, fixture.manager)
	require.NoError(t, err)
	t.Cleanup(services.Close)
	require.Same(t, fixture.pool, services.Pool())
	require.Same(t, fixture.manager, services.Manager())
	require.Same(t, fixture.runtime.provider, fixture.manager.translationCacheProvider)
	require.NoError(t, ValidateSQLPool(fixture.pool, services))
	require.ErrorIs(t, ValidateSQLPool(fixture.pool, nil), ErrSQLPoolOwned)
	require.ErrorIs(t, ValidateSQLPool(nil, services), ErrSQLPoolConfiguration)

	other := newSQLPoolFixture(t)
	require.NoError(t, ValidateSQLPool(other.pool, nil))
	require.ErrorIs(t, ValidateSQLPool(other.pool, services), ErrSQLPoolConfiguration)

	duplicate, err := BindSQLPool(fixture.pool, fixture.manager)
	require.ErrorIs(t, err, ErrSQLPoolOwned)
	require.Nil(t, duplicate)

	require.NoError(t, services.ClaimExecution())
	require.ErrorIs(t, services.ClaimExecution(), ErrSQLPoolOwned)

	ordinary, err := AcquireSQLSession(t.Context(), fixture.pool, Config{})
	require.ErrorIs(t, err, ErrSQLPoolOwned)
	require.Nil(t, ordinary)

	native := NewDriver(0, fixture.pool)
	t.Cleanup(native.SchemaManager.Close)

	for name, operation := range map[string]func() error{
		"read":        func() error { return native.ReadTransaction(t.Context(), nil) },
		"write":       func() error { return native.WriteTransaction(t.Context(), nil) },
		"raw":         func() error { return native.Run(t.Context(), sqlSessionTestGuardQuery, nil) },
		"wipe":        func() error { return native.WipeGraph(t.Context(), nil) },
		"metadata":    func() error { return native.RefreshKinds(t.Context()) },
		"vacuum":      func() error { return native.OptimizeStorage(t.Context()) },
		"warm":        func() error { return native.WarmStatements(t.Context(), sqlSessionTestGuardQuery) },
		"warm policy": func() error { return native.SetStatementWarmupPolicy(t.Context(), sqlSessionTestGuardQuery) },
		"close":       func() error { return native.Close(t.Context()) },
	} {
		t.Run(name, func(t *testing.T) {
			require.ErrorIs(t, operation(), ErrSQLPoolOwned)
		})
	}

	require.Zero(t, fixture.pool.Stat().TotalConns())
	require.False(t, fixture.runtime.provider.closed)
	_, err = fixture.manager.ParseQuery("RETURN 1")
	require.NoError(t, err)

	services.Close()
	services.Close()
	require.True(t, fixture.runtime.provider.closed)
	require.Nil(t, poolRuntimeFor(fixture.pool))
	require.ErrorIs(t, services.ClaimExecution(), ErrSQLPoolClosed)
	closed, err := services.Acquire(t.Context(), Config{})
	require.ErrorIs(t, err, ErrSQLPoolClosed)
	require.Nil(t, closed)
}

// TestSQLPoolRefreshUsesExistingLease replaces catalog/cache generations through actual SQL ownership.
func TestSQLPoolRefreshUsesExistingLease(t *testing.T) {
	fixture := newSQLPoolFixture(t)
	services, err := BindSQLPool(fixture.pool, fixture.manager)
	require.NoError(t, err)
	t.Cleanup(services.Close)

	var (
		leased = newSQLSessionFixture(t, Config{
			QueryExecMode: pgx.QueryExecModeSimpleProtocol,
		})
		physical = &pgx.Conn{}
	)
	leased.session.pool = fixture.pool
	fixture.runtime.provider.registerConnection(physical)
	before := fixture.runtime.provider.generation
	fixture.runtime.provider.states[physical].workspaceReadyGeneration = before
	fixture.runtime.provider.states[physical].workspace.Ready = true

	leased.connection.ExpectQuery(sqlPoolTestCatalogQuery).WillReturnRows(
		pgxmock.NewRows([]string{"id", "name"}).AddRow(sqlPoolTestKindID, sqlPoolTestKind),
	).RowsWillBeClosed()

	require.NoError(t, services.RefreshMetadata(t.Context(), leased.session))
	require.Equal(t, graph.StringKind(sqlPoolTestKind), fixture.manager.GetKindIDsByKind()[sqlPoolTestKindID])
	require.False(t, fixture.manager.kindCache.pending())
	require.Greater(t, fixture.runtime.provider.generation, before)
	require.False(t, fixture.runtime.provider.states[physical].workspace.Ready)
	require.Zero(t, fixture.pool.Stat().TotalConns())
	require.Zero(t, leased.connection.releases)

	leased.session.FinishSQL()
	require.Empty(t, leased.session.metadata)
	require.Zero(t, leased.connection.releases)
	leased.session.Release()
	require.Equal(t, 1, leased.connection.releases)
}

// TestSQLPoolRefreshFailureRetainsRecoveryRequest prevents a failed refresh from acknowledging stale metadata.
func TestSQLPoolRefreshFailureRetainsRecoveryRequest(t *testing.T) {
	var (
		fixture = newSQLPoolFixture(t)
		failure = errors.New("catalog unavailable during guarded activation")
	)
	services, err := BindSQLPool(fixture.pool, fixture.manager)
	require.NoError(t, err)
	t.Cleanup(services.Close)

	leased := newSQLSessionFixture(t, Config{})
	leased.session.pool = fixture.pool
	leased.connection.ExpectQuery(sqlPoolTestCatalogQuery).WillReturnError(failure)
	require.ErrorIs(t, services.RefreshMetadata(t.Context(), leased.session), failure)
	require.True(t, fixture.manager.kindCache.pending())
	require.Zero(t, leased.connection.releases)
}

// TestSQLPoolRefreshRejectsUnsafeSessions excludes foreign, active, finished and canceled SQL scopes.
func TestSQLPoolRefreshRejectsUnsafeSessions(t *testing.T) {
	fixture := newSQLPoolFixture(t)
	services, err := BindSQLPool(fixture.pool, fixture.manager)
	require.NoError(t, err)
	t.Cleanup(services.Close)

	require.ErrorIs(t, services.RefreshMetadata(t.Context(), nil), ErrSQLPoolRefreshSession)
	leased := newSQLSessionFixture(t, Config{})
	require.ErrorIs(t, services.RefreshMetadata(t.Context(), leased.session), ErrSQLPoolRefreshSession)
	leased.session.pool = fixture.pool

	leased.connection.ExpectBegin()
	require.NoError(t, leased.session.BeginSQL(t.Context()))
	require.ErrorIs(t, services.RefreshMetadata(t.Context(), leased.session), ErrSQLPoolRefreshSession)
	leased.connection.ExpectRollback()
	leased.session.FinishSQL()
	require.ErrorIs(t, services.RefreshMetadata(t.Context(), leased.session), ErrSQLPoolRefreshSession)

	canceled := newSQLSessionFixture(t, Config{})
	canceled.session.pool = fixture.pool
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	require.ErrorIs(t, services.RefreshMetadata(ctx, canceled.session), context.Canceled)

	services.Close()
	require.ErrorIs(t, services.RefreshMetadata(t.Context(), canceled.session), ErrSQLPoolClosed)
}

// TestSQLPoolBindingSerializesNativeClose preserves one winner without exposing a torn-down runtime.
func TestSQLPoolBindingSerializesNativeClose(t *testing.T) {
	for range sqlPoolTestBindingRaces {
		var (
			fixture = newSQLPoolFixture(t)
			native  = NewDriver(0, fixture.pool)
			closed  = make(chan error, sqlPoolTestSignalCapacity)
			joined  sync.WaitGroup
		)
		t.Cleanup(native.SchemaManager.Close)
		joined.Add(1)
		go func() {
			defer joined.Done()
			closed <- native.Close(t.Context())
		}()

		if services, err := BindSQLPool(fixture.pool, fixture.manager); err == nil {
			require.ErrorIs(t, <-closed, ErrSQLPoolOwned)
			services.Close()
		} else {
			require.True(t, errors.Is(err, ErrSQLPoolClosed) || errors.Is(err, ErrSQLPoolConfiguration))
			require.NoError(t, <-closed)
		}
		joined.Wait()
	}
}
