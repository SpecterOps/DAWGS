package pg

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"time"
	"weak"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// poolInitConnectionTimeout bounds initial pgx pool connection setup.
const poolInitConnectionTimeout = 10 * time.Second

// poolRuntime owns the connection-local state of a pool created by NewPool or
// NewPoolWithRuntimeConfig.
type poolRuntime struct {
	// bindingMu serializes supplied-session ownership transfer with the start of shutdown.
	bindingMu sync.Mutex

	// sqlOwner excludes independent native execution after a supplied-session consumer binds.
	sqlOwner atomic.Pointer[SQLPool]

	// closed prevents ownership transfer and acquisitions once runtime teardown starts.
	closed atomic.Bool

	// pool is weak because copied configuration callbacks can outlive their
	// original pool. Drivers retain their pools strongly while using them.
	pool weak.Pointer[pgxpool.Pool]

	// provider owns cache state associated with each physical connection.
	provider *connectionCacheProvider

	// warmups supplies the persistent statement warm-up set to new connections.
	warmups *statementWarmupPolicy

	// initializeConnection retains the composed connection setup hook. The
	// pool owns this runtime through its bound afterConnect callback.
	initializeConnection func(context.Context, *pgx.Conn) error

	// closeOnce prevents duplicate pool and provider teardown.
	closeOnce sync.Once
}

// poolRuntimes associates a pool constructed by this package with the
// connection-local state owned by its lifecycle hooks. Both sides are weak so
// the registry owns neither pools nor runtime state. Directly closed pools can
// be reclaimed when their callers release them, including pools that never
// opened a physical connection.
var poolRuntimes sync.Map // map[weak.Pointer[pgxpool.Pool]]weak.Pointer[poolRuntime]

func registerPoolRuntime(pool *pgxpool.Pool, owner *poolRuntime) {
	if pool != nil && owner != nil {
		key := weak.Make(pool)
		poolRuntimes.Store(key, weak.Make(owner))
		// The cleanup and its argument must not retain either side of the
		// association. Only the weak key survives until collection.
		runtime.AddCleanup(pool, unregisterPoolRuntime, key)
	}
}

func unregisterPoolRuntime(key weak.Pointer[pgxpool.Pool]) {
	poolRuntimes.Delete(key)
}

func poolRuntimeFor(pool *pgxpool.Pool) *poolRuntime {
	if pool == nil {
		return nil
	}
	if value, found := poolRuntimes.Load(weak.Make(pool)); found {
		owner := value.(weak.Pointer[poolRuntime]).Value()
		runtime.KeepAlive(pool)
		return owner
	}
	return nil
}

func (s *poolRuntime) afterConnect(ctx context.Context, conn *pgx.Conn) error {
	return s.initializeConnection(ctx, conn)
}

// statementWarmupPolicy retains only normalized SQL selected by an operator.
// It is deliberately empty by default and is shared with AfterConnect so new
// physical connections receive the same warming policy as current ones.
type statementWarmupPolicy struct {
	// lock serializes snapshots and replacements of the operator-selected warm set.
	lock sync.RWMutex

	// statements contains normalized SQL identities and text for future connections.
	statements []preparedStatementWarmup

	// generation advances on every replacement, including a clear. Connections
	// use it to ensure initialization does not finish with an obsolete policy.
	generation uint64
}

// snapshot returns the current generation and an independent view of its warm set.
func (s *statementWarmupPolicy) snapshot() (uint64, []preparedStatementWarmup) {
	if s == nil {
		return 0, nil
	}
	s.lock.RLock()
	defer s.lock.RUnlock()
	return s.generation, append([]preparedStatementWarmup(nil), s.statements...)
}

// replace atomically installs a copy of the supplied warm set.
func (s *statementWarmupPolicy) replace(statements []preparedStatementWarmup) {
	s.lock.Lock()
	defer s.lock.Unlock()
	s.statements = append([]preparedStatementWarmup(nil), statements...)
	s.generation++
}

// isCurrent reports whether generation is still the published policy.
func (s *statementWarmupPolicy) isCurrent(generation uint64) bool {
	if s == nil {
		return generation == 0
	}
	s.lock.RLock()
	defer s.lock.RUnlock()
	return s.generation == generation
}

// warmCurrentStatementPolicy keeps a newly established connection from
// completing initialization against a policy superseded during preparation.
func warmCurrentStatementPolicy(warmups *statementWarmupPolicy, warm func([]preparedStatementWarmup) error) error {
	for {
		generation, statements := warmups.snapshot()
		if err := warm(statements); err != nil {
			return err
		}
		if warmups.isCurrent(generation) {
			return nil
		}
	}
}

// poolLifecycleHooks groups the driver lifecycle hooks composed into pgx.
type poolLifecycleHooks struct {
	// afterConnect initializes a newly established physical connection.
	afterConnect func(context.Context, *pgx.Conn) error

	// afterRelease validates a connection before it returns to the pool.
	afterRelease func(*pgx.Conn) bool
}

// productionPoolLifecycleHooks returns the stable PostgreSQL connection lifecycle hooks.
func productionPoolLifecycleHooks() poolLifecycleHooks {
	return poolLifecycleHooks{
		afterConnect: AfterPooledConnectionEstablished,
		afterRelease: AfterPooledConnectionRelease,
	}
}

// composePoolConfig copies caller configuration and composes v2 cache lifecycle hooks.
func composePoolConfig(poolConfig *pgxpool.Config, runtimeConfig RuntimeConfig, provider *connectionCacheProvider, warmups *statementWarmupPolicy, hooks poolLifecycleHooks) (*pgxpool.Config, error) {
	if poolConfig == nil || poolConfig.ConnConfig == nil {
		return nil, fmt.Errorf("PostgreSQL pool config is required")
	}
	if provider == nil {
		return nil, fmt.Errorf("connection cache provider is required")
	}
	if err := runtimeConfig.validate(); err != nil {
		return nil, err
	}

	configuredPool := poolConfig.Copy()
	callerAfterConnect := configuredPool.AfterConnect
	callerAfterRelease := configuredPool.AfterRelease
	callerBeforeClose := configuredPool.BeforeClose

	poolLimits := runtimeConfig.resolvedPoolConfig()
	configuredPool.MinConns = poolLimits.MinConnections
	configuredPool.MaxConns = poolLimits.MaxConnections
	configuredPool.AfterConnect = func(ctx context.Context, conn *pgx.Conn) error {
		if hooks.afterConnect != nil {
			if err := hooks.afterConnect(ctx, conn); err != nil {
				return err
			}
		}
		if callerAfterConnect != nil {
			if err := callerAfterConnect(ctx, conn); err != nil {
				return err
			}
		}
		provider.registerConnection(conn)
		if err := warmCurrentStatementPolicy(warmups, func(statements []preparedStatementWarmup) error {
			return provider.warmStatementsForConnection(conn, statements, func(name, sql string) error {
				_, err := conn.Prepare(ctx, name, sql)
				return err
			})
		}); err != nil {
			return err
		}
		return nil
	}
	configuredPool.AfterRelease = func(conn *pgx.Conn) bool {
		if hooks.afterRelease != nil && !hooks.afterRelease(conn) {
			return false
		}
		if callerAfterRelease != nil && !callerAfterRelease(conn) {
			return false
		}
		return true
	}
	configuredPool.BeforeClose = func(conn *pgx.Conn) {
		provider.removeConnection(conn)
		if callerBeforeClose != nil {
			callerBeforeClose(conn)
		}
	}
	return configuredPool, nil
}

// NewPoolWithRuntimeConfig constructs a PostgreSQL pool with connection-local
// cache state. It copies poolConfig before composing required and caller
// lifecycle hooks, leaving the caller's configuration reusable.
func NewPoolWithRuntimeConfig(ctx context.Context, poolConfig *pgxpool.Config, config RuntimeConfig) (*pgxpool.Pool, error) {
	if ctx == nil {
		return nil, fmt.Errorf("pool context is required")
	}
	provider, err := newConnectionCacheProvider(config)
	if err != nil {
		return nil, err
	}
	warmups := &statementWarmupPolicy{}
	configuredPool, err := composePoolConfig(poolConfig, config, provider, warmups, productionPoolLifecycleHooks())
	if err != nil {
		provider.close()
		return nil, err
	}
	owner := &poolRuntime{
		provider:             provider,
		warmups:              warmups,
		initializeConnection: configuredPool.AfterConnect,
	}
	configuredPool.AfterConnect = owner.afterConnect

	poolCtx, cancel := context.WithTimeout(ctx, poolInitConnectionTimeout)
	defer cancel()
	underlying, err := pgxpool.NewWithConfig(poolCtx, configuredPool)
	if err != nil {
		provider.close()
		return nil, err
	}
	owner.pool = weak.Make(underlying)

	registerPoolRuntime(underlying, owner)
	return underlying, nil
}

// SetStatementWarmupPolicy replaces the opt-in warm set, prepares it on
// currently idle connections, and applies it to every subsequently created
// physical connection. Passing no statements clears the future warm set.
func (s *poolRuntime) setStatementWarmupPolicy(ctx context.Context, statements ...string) error {
	if s == nil || s.pool.Value() == nil || s.provider == nil || s.warmups == nil {
		return fmt.Errorf("PostgreSQL pool runtime is not initialized")
	}
	warmups, err := normalizePreparedStatementWarmups(statements)
	if err != nil {
		return err
	}
	s.warmups.replace(warmups)
	return s.warmPreparedStatements(ctx, warmups)
}

// close retires all runtime state after the owner closes the pool.
func (s *poolRuntime) close() {
	if s == nil {
		return
	}
	s.closeOnce.Do(func() {
		s.bindingMu.Lock()
		s.closed.Store(true)
		s.bindingMu.Unlock()

		if pool := s.pool.Value(); pool != nil {
			pool.Close()
		}
		unregisterPoolRuntime(s.pool)
		if s.provider != nil {
			s.provider.close()
		}
		s.sqlOwner.Store(nil)
	})
}

// beginNativeClose excludes a concurrent supplied-session transfer before native teardown.
func (s *poolRuntime) beginNativeClose() error {
	s.bindingMu.Lock()
	defer s.bindingMu.Unlock()

	if s.sqlOwner.Load() != nil {
		return ErrSQLPoolOwned
	}
	s.closed.Store(true)

	return nil
}

// Reset closes idle physical connections and causes acquired connections to be
// closed when released. BeforeClose retires every affected connection cache.
// Use it after an out-of-band schema change that can affect registered types
// or generated SQL.
func (s *poolRuntime) reset() {
	if s != nil {
		if pool := s.pool.Value(); pool != nil {
			pool.Reset()
		}
	}
}

// WarmStatements prepares the supplied PostgreSQL SQL on every currently
// idle physical connection. It never executes the SQL. Call it after schema
// assertion, ideally while the pool is otherwise quiescent; newly created
// connections warm lazily through pgx's normal CacheStatement behavior.
func (s *poolRuntime) warmStatements(ctx context.Context, statements ...string) error {
	if s == nil || s.pool.Value() == nil || s.provider == nil {
		return fmt.Errorf("PostgreSQL pool runtime is not initialized")
	}
	warmups, err := normalizePreparedStatementWarmups(statements)
	if err != nil {
		return err
	}
	return s.warmPreparedStatements(ctx, warmups)
}

// warmPreparedStatements prepares a normalized warm set on idle connections.
func (s *poolRuntime) warmPreparedStatements(ctx context.Context, warmups []preparedStatementWarmup) error {
	if len(warmups) == 0 {
		return nil
	}
	pool := s.pool.Value()
	if pool == nil {
		return fmt.Errorf("PostgreSQL pool runtime is not initialized")
	}

	connections := pool.AcquireAllIdle(ctx)
	if len(connections) == 0 {
		connection, err := pool.Acquire(ctx)
		if err != nil {
			return err
		}
		connections = []*pgxpool.Conn{connection}
	}
	defer func() {
		for _, connection := range connections {
			connection.Release()
		}
	}()

	var errs []error
	for _, connection := range connections {
		if err := s.provider.warmStatementsForConnection(connection.Conn(), warmups, func(name, sql string) error {
			_, err := connection.Conn().Prepare(ctx, name, sql)
			return err
		}); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}
