package pg

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5/pgxpool"
)

var (
	// ErrSQLPoolConfiguration rejects missing, foreign or active pool services.
	ErrSQLPoolConfiguration = errors.New("SQL pool binding requires an idle managed pool and its own metadata manager")

	// ErrSQLPoolOwned rejects execution or teardown outside a pool's supplied-session owner.
	ErrSQLPoolOwned = errors.New("PostgreSQL pool belongs to an independent SQL execution owner")

	// ErrSQLPoolClosed rejects supplied-session work after its configured runtime starts closing.
	ErrSQLPoolClosed = errors.New("SQL pool services are closed")

	// ErrSQLPoolRefreshSession rejects metadata refresh outside the owner's idle autocommit lease.
	ErrSQLPoolRefreshSession = errors.New("SQL pool metadata refresh requires its own idle autocommit session")
)

// SQLPool retains the community connection hooks, caches and metadata services
// for one independent supplied-session consumer. Bind after startup schema and
// default-graph setup, while the pool is quiescent. Native driver execution and
// unbound SQL acquisition are rejected after binding. Raw pgx pool access remains
// a trusted caller responsibility. Close only after the consumer drains work.
type SQLPool struct {
	// pool supplies the physical connections and remains available for graph interface assembly.
	pool *pgxpool.Pool

	// runtime owns connection initialization, cache generations and deterministic teardown.
	runtime *poolRuntime

	// manager supplies the shared metadata algorithm and compilation caches for this owner.
	manager *SchemaManager

	// executionClaimed transfers teardown to one consumer while holding runtime.bindingMu.
	executionClaimed bool
}

// BindSQLPool transfers an idle community-managed pool and its metadata manager
// to one supplied-session owner without acquiring connections or running SQL.
// Failure transfers nothing. Callers must serialize binding with startup setup;
// concurrent ordinary acquisitions revalidate ownership before exposing a lease.
func BindSQLPool(pool *pgxpool.Pool, manager *SchemaManager) (*SQLPool, error) {
	if pool == nil || manager == nil || manager.pool != pool {
		return nil, ErrSQLPoolConfiguration
	} else if owner := poolRuntimeFor(pool); owner == nil {
		return nil, ErrSQLPoolConfiguration
	} else {
		owner.bindingMu.Lock()
		defer owner.bindingMu.Unlock()

		if owner.closed.Load() {
			return nil, ErrSQLPoolClosed
		}
		if owner.sqlOwner.Load() != nil {
			return nil, ErrSQLPoolOwned
		}
		if manager.translationCacheProvider != nil && manager.translationCacheProvider != owner.provider {
			return nil, ErrSQLPoolConfiguration
		}

		binding := &SQLPool{
			pool:    pool,
			runtime: owner,
			manager: manager,
		}
		owner.sqlOwner.Store(binding)
		if pool.Stat().AcquiredConns() != 0 {
			owner.sqlOwner.Store(nil)
			return nil, ErrSQLPoolConfiguration
		}

		manager.translationCacheProvider = owner.provider
		manager.invalidateKindMetadata()

		return binding, nil
	}
}

// sqlPoolAccessError checks execution identity without borrowing a connection.
func sqlPoolAccessError(owner *poolRuntime, binding *SQLPool) error {
	if owner == nil {
		return nil
	}
	if owner.closed.Load() && binding != nil {
		return ErrSQLPoolClosed
	}
	if claimed := owner.sqlOwner.Load(); claimed != nil && claimed != binding {
		return ErrSQLPoolOwned
	}

	return nil
}

// ValidateSQLPool checks a consumer's declared runtime binding before assembly
// transfers teardown. A nil binding accepts only an ordinary unbound pool.
// The check performs no SQL and leaves ownership unchanged on failure.
func ValidateSQLPool(pool *pgxpool.Pool, binding *SQLPool) error {
	if pool == nil {
		return ErrSQLPoolConfiguration
	}

	owner := poolRuntimeFor(pool)
	if binding != nil && (binding.pool != pool || binding.runtime != owner) {
		return ErrSQLPoolConfiguration
	}

	return sqlPoolAccessError(owner, binding)
}

// acquireSQLConnection checks pool ownership before and after a potentially blocked acquisition.
func acquireSQLConnection(ctx context.Context, pool *pgxpool.Pool, binding *SQLPool) (*pgxpool.Conn, error) {
	if pool == nil {
		return nil, ErrSQLSessionPoolRequired
	}

	owner := poolRuntimeFor(pool)
	if err := sqlPoolAccessError(owner, binding); err != nil {
		return nil, err
	} else if connection, err := pool.Acquire(ctx); err != nil {
		return nil, err
	} else if err := sqlPoolAccessError(owner, binding); err != nil {
		connection.Release()
		return nil, err
	} else {
		return connection, nil
	}
}

// Pool returns the bound pool for the independent driver's existing constructor boundary.
func (s *SQLPool) Pool() *pgxpool.Pool { return s.pool }

// Manager returns the actual shared metadata manager without a parallel mapping implementation.
func (s *SQLPool) Manager() *SchemaManager { return s.manager }

// ClaimExecution transfers operation and teardown orchestration to one consumer.
// It runs without SQL, and a failed claim changes no ownership state.
func (s *SQLPool) ClaimExecution() error {
	s.runtime.bindingMu.Lock()
	defer s.runtime.bindingMu.Unlock()

	if err := sqlPoolAccessError(s.runtime, s); err != nil {
		return err
	}
	if s.executionClaimed {
		return ErrSQLPoolOwned
	}
	s.executionClaimed = true

	return nil
}

// Acquire obtains a community-owned SQL session in this execution domain, without SQL begin.
func (s *SQLPool) Acquire(ctx context.Context, config Config) (SQLSession, error) {
	if err := sqlPoolAccessError(s.runtime, s); err != nil {
		return nil, err
	}

	return acquireSQLSession(ctx, s.pool, config, s)
}

// RefreshMetadata reloads committed kinds on the caller's existing autocommit
// session and retires schema-sensitive connection state. The caller serializes
// catalog changes and admission; this service supplies no ownership policy.
// It acquires no second lease and never begins or commits SQL.
func (s *SQLPool) RefreshMetadata(ctx context.Context, session SQLSession) error {
	if err := sqlPoolAccessError(s.runtime, s); err != nil {
		return err
	} else if leased, ok := session.(*pooledSQLSession); !ok || leased == nil || leased.pool != s.pool {
		return ErrSQLPoolRefreshSession
	} else if leased.tx != nil || leased.finished || leased.committed || leased.released || leased.discardConnection || leased.config.Options.BeginQuery != "" {
		return ErrSQLPoolRefreshSession
	} else if err := leased.closeRows(ctx); err != nil {
		return err
	} else if !leased.metadataSQLState().canRefresh {
		return ErrSQLPoolRefreshSession
	} else if metadata, err := s.manager.bindMetadata(ctx, session, nil, false); err != nil {
		return err
	} else if err := s.manager.refreshKindCatalog(ctx, metadata.mapper); err != nil {
		return err
	} else {
		s.pool.Reset()
		return nil
	}
}

// Close releases metadata caches, physical connections and connection caches once
// the independent owner has drained foreground and control-plane operations.
func (s *SQLPool) Close() {
	s.manager.Close()
	s.runtime.close()
}
