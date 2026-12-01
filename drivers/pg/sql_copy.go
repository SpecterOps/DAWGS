package pg

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
)

var (
	// ErrSQLCopySessionRequired rejects COPY without a community-owned SQL lifecycle.
	ErrSQLCopySessionRequired = errors.New("COPY requires a community-owned SQL session")
)

// CopyFromSQL streams rows through the session's already active transaction.
// It never begins or completes SQL. Failure remains attached to the actual SQL
// owner so an ignored COPY error cannot become a successful commit.
func CopyFromSQL(ctx context.Context, session SQLSession, table pgx.Identifier, columns []string, source pgx.CopyFromSource) (int64, error) {
	owned, ok := session.(*pooledSQLSession)
	if !ok || owned == nil {
		return 0, ErrSQLCopySessionRequired
	}
	if _, err := owned.executor(); err != nil {
		return 0, err
	}
	if owned.finished || owned.committed {
		return 0, ErrSQLSessionFinished
	}
	if owned.tx == nil {
		return 0, ErrSQLTransactionRequired
	}
	if err := owned.closeRows(ctx); err != nil {
		return 0, err
	}

	owned.transactionSQLIssued = true
	if count, err := owned.tx.CopyFrom(ctx, table, columns, source); err != nil {
		owned.rowErr = errors.Join(owned.rowErr, err)
		return 0, err
	} else {
		return count, nil
	}
}
