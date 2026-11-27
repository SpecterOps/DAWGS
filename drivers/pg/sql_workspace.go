package pg

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
)

// initializeWriteReadWorkspacesQuery prepares server-owned temporary tables on the current autocommit lease.
const initializeWriteReadWorkspacesQuery = "select public.dawgs_ensure_read_workspaces_v1()"

var (
	// ErrSQLPoolWorkspaceSession rejects workspace setup outside the owner's idle pre-BEGIN lease.
	ErrSQLPoolWorkspaceSession = errors.New("SQL workspace setup requires its own idle autocommit session before BEGIN")
)

// ensureReadWorkspaceForConnection acknowledges the complete read-only workspace
// only after successful autocommit setup in the current physical generation.
// Stable-snapshot readiness alone cannot satisfy this stronger requirement.
func (s *connectionCacheProvider) ensureReadWorkspaceForConnection(conn *pgx.Conn, initialize func() error) error {
	s.lock.RLock()

	var (
		cachedState      = s.states[conn]
		schemaGeneration = s.generation
		workspaceReady   = cachedState != nil && !s.closed && cachedState.readWorkspaceReadyGeneration == schemaGeneration
	)
	s.lock.RUnlock()

	if workspaceReady {
		return nil
	}

	if err := initialize(); err != nil {
		return err
	}

	s.lock.Lock()
	defer s.lock.Unlock()

	if cachedState != nil && s.states[conn] == cachedState && !s.closed && s.generation == schemaGeneration {
		cachedState.readWorkspaceReadyGeneration = schemaGeneration
	}

	return nil
}

// EnsureReadWorkspaces initializes server-owned temporary traversal tables on
// this owner's existing autocommit lease before read-only BEGIN. The consumer
// installs compatible SQL functions and holds its own guards; this service
// supplies no schema installation or ownership policy and acquires no lease.
// Success is retained per physical connection and schema generation.
func (s *SQLPool) EnsureReadWorkspaces(ctx context.Context, session SQLSession) error {
	if err := sqlPoolAccessError(s.runtime, s); err != nil {
		return err
	} else if leased, ok := session.(*pooledSQLSession); !ok || leased == nil || leased.pool != s.pool {
		return ErrSQLPoolWorkspaceSession
	} else if leased.tx != nil || leased.finished || leased.committed || leased.released || leased.discardConnection || leased.config.Options.BeginQuery != "" {
		return ErrSQLPoolWorkspaceSession
	} else if err := leased.closeRows(ctx); err != nil {
		return err
	} else {
		return s.runtime.provider.ensureReadWorkspaceForConnection(leased.physicalConnection, func() error {
			if _, err := leased.ExecSQL(ctx, initializeWriteReadWorkspacesQuery); err != nil {
				return fmt.Errorf("initialize read-only traversal workspaces: %w", err)
			}

			return nil
		})
	}
}
