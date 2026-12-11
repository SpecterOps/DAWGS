package pg

import (
	"context"
	"errors"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/pashagolub/pgxmock/v6"
	"github.com/stretchr/testify/require"
)

// readWorkspaceTestTransition identifies the provider lifecycle change injected during initialization.
type readWorkspaceTestTransition string

const (
	// readWorkspaceAdvanceGeneration invalidates readiness while the initializer is still running.
	readWorkspaceAdvanceGeneration readWorkspaceTestTransition = "generation"

	// readWorkspaceRetireConnection replaces the physical connection's provider registration during setup.
	readWorkspaceRetireConnection readWorkspaceTestTransition = "retirement"

	// readWorkspaceCloseProvider prevents setup from acknowledging a closed connection domain.
	readWorkspaceCloseProvider readWorkspaceTestTransition = "close"

	// readWorkspaceTestResultRows represents the initializer's single command result in SQL expectations.
	readWorkspaceTestResultRows int64 = 1

	// readWorkspaceTestCustomBegin models a caller-supplied BEGIN that workspace setup must reject.
	readWorkspaceTestCustomBegin = "begin"
)

// TestSQLReadWorkspaceReadiness requires complete setup independently of stable-snapshot readiness.
func TestSQLReadWorkspaceReadiness(t *testing.T) {
	var (
		fixture  = newSQLPoolFixture(t)
		leased   = newSQLSessionFixture(t, Config{})
		physical = &pgx.Conn{}
		provider = fixture.runtime.provider
		failure  = errors.New("temporary workspace creation failed")
	)

	services, err := BindSQLPool(fixture.pool, fixture.manager)
	require.NoError(t, err)

	leased.session.pool, leased.session.physicalConnection = fixture.pool, physical
	provider.registerConnection(physical)
	require.NoError(t, provider.ensureWorkspaceForConnection(physical, func() error { return nil }))

	leased.connection.ExpectExec(initializeWriteReadWorkspacesQuery).WillReturnError(failure)
	require.ErrorIs(t, services.EnsureReadWorkspaces(t.Context(), leased.session), failure)
	require.Zero(t, provider.states[physical].readWorkspaceReadyGeneration)

	leased.connection.ExpectExec(initializeWriteReadWorkspacesQuery).WillReturnResult(pgxmock.NewResult(sqlSessionTestSelectTag, readWorkspaceTestResultRows))
	require.NoError(t, services.EnsureReadWorkspaces(t.Context(), leased.session))
	require.NoError(t, services.EnsureReadWorkspaces(t.Context(), leased.session))
	require.Equal(t, provider.generation, provider.states[physical].readWorkspaceReadyGeneration)

	provider.advanceSchemaGeneration()
	leased.connection.ExpectExec(initializeWriteReadWorkspacesQuery).WillReturnResult(pgxmock.NewResult(sqlSessionTestSelectTag, readWorkspaceTestResultRows))
	require.NoError(t, services.EnsureReadWorkspaces(t.Context(), leased.session))
	require.Equal(t, provider.generation, provider.states[physical].readWorkspaceReadyGeneration)

	provider.removeConnection(physical)
	provider.registerConnection(physical)
	leased.connection.ExpectExec(initializeWriteReadWorkspacesQuery).WillReturnResult(pgxmock.NewResult(sqlSessionTestSelectTag, readWorkspaceTestResultRows))
	require.NoError(t, services.EnsureReadWorkspaces(t.Context(), leased.session))
	require.Zero(t, leased.connection.releases)

	leased.connection.ExpectBegin()
	require.NoError(t, leased.session.BeginSQL(t.Context()))

	leased.connection.ExpectRollback()
}

// TestSQLReadWorkspaceReadinessRejectsSupersededSetup cannot acknowledge an obsolete generation or retired connection.
func TestSQLReadWorkspaceReadinessRejectsSupersededSetup(t *testing.T) {
	for _, transition := range []readWorkspaceTestTransition{readWorkspaceAdvanceGeneration, readWorkspaceRetireConnection, readWorkspaceCloseProvider} {
		t.Run(string(transition), func(t *testing.T) {
			var (
				provider, _, physical = newTestCache(t, sqlPoolTestCacheEntries)
				state                 = provider.states[physical]
			)

			require.NoError(t, provider.ensureReadWorkspaceForConnection(physical, func() error {
				switch transition {
				case readWorkspaceAdvanceGeneration:
					provider.advanceSchemaGeneration()

				case readWorkspaceRetireConnection:
					provider.removeConnection(physical)
					provider.registerConnection(physical)

				case readWorkspaceCloseProvider:
					provider.close()
				}

				return nil
			}))
			require.Zero(t, state.readWorkspaceReadyGeneration)
		})
	}
}

// TestSQLReadWorkspaceRejectsUnsafeSessions keeps setup before BEGIN and cancellation ahead of ready-cache reuse.
func TestSQLReadWorkspaceRejectsUnsafeSessions(t *testing.T) {
	fixture := newSQLPoolFixture(t)

	services, err := BindSQLPool(fixture.pool, fixture.manager)
	require.NoError(t, err)
	require.ErrorIs(t, services.EnsureReadWorkspaces(t.Context(), nil), ErrSQLPoolWorkspaceSession)

	leased := newSQLSessionFixture(t, Config{})
	require.ErrorIs(t, services.EnsureReadWorkspaces(t.Context(), leased.session), ErrSQLPoolWorkspaceSession)
	leased.session.pool = fixture.pool

	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	require.ErrorIs(t, services.EnsureReadWorkspaces(ctx, leased.session), context.Canceled)

	leased.session.config.Options.BeginQuery = readWorkspaceTestCustomBegin
	require.ErrorIs(t, services.EnsureReadWorkspaces(t.Context(), leased.session), ErrSQLPoolWorkspaceSession)
	leased.session.config.Options.BeginQuery = ""

	leased.connection.ExpectBegin()
	require.NoError(t, leased.session.BeginSQL(t.Context()))
	require.ErrorIs(t, services.EnsureReadWorkspaces(t.Context(), leased.session), ErrSQLPoolWorkspaceSession)

	leased.connection.ExpectRollback()
	leased.session.FinishSQL()
	require.ErrorIs(t, services.EnsureReadWorkspaces(t.Context(), leased.session), ErrSQLPoolWorkspaceSession)
	leased.session.Release()
	require.ErrorIs(t, services.EnsureReadWorkspaces(t.Context(), leased.session), ErrSQLPoolWorkspaceSession)

	services.Close()
	require.ErrorIs(t, services.EnsureReadWorkspaces(t.Context(), leased.session), ErrSQLPoolClosed)
}
