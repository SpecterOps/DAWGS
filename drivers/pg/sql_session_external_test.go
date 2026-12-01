package pg_test

import (
	"context"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/specterops/dawgs/drivers/pg"
	"github.com/stretchr/testify/require"
)

const (
	// externalSQLSessionConnectionString is unused because acquisition starts with canceled context.
	externalSQLSessionConnectionString = "postgresql://dawgs:weneedbetterpasswords@localhost:65432/dawgs"

	// sqlSessionPublicMinConnections prevents background connections in public API tests.
	sqlSessionPublicMinConnections = 0

	// sqlSessionPublicMaxConnections bounds public API pools so retained leases are observable.
	sqlSessionPublicMaxConnections = 1
)

// TestAcquireSQLSessionMissingAndCanceledPool checks public error paths without database access.
func TestAcquireSQLSessionMissingAndCanceledPool(t *testing.T) {
	session, err := pg.AcquireSQLSession(context.Background(), nil, pg.Config{})
	require.ErrorIs(t, err, pg.ErrSQLSessionPoolRequired)
	require.Nil(t, session)

	poolConfig, err := pgxpool.ParseConfig(externalSQLSessionConnectionString)
	require.NoError(t, err)
	poolConfig.MinConns = sqlSessionPublicMinConnections
	poolConfig.MaxConns = sqlSessionPublicMaxConnections

	pool, err := pgxpool.NewWithConfig(context.Background(), poolConfig)
	require.NoError(t, err)
	defer pool.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	cancel()

	session, err = pg.AcquireSQLSession(ctx, pool, pg.Config{})
	require.ErrorIs(t, err, context.Canceled)
	require.Nil(t, session)
	require.Zero(t, pool.Stat().AcquiredConns())
}
