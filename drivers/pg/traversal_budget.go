package pg

import (
	"context"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/specterops/dawgs/cypher/models/cypher"
)

const (
	// initializeTraversalBudgetQuery isolates SQL traversal accounting for one open-range request.
	initializeTraversalBudgetQuery = "select set_config('dawgs.traversal_token', $1, true)"
)

// traversalRequestSequence prevents token reuse among requests sharing a process clock tick.
var traversalRequestSequence atomic.Uint64

// PrepareTraversalBudget resets SQL traversal accounting only for open-range syntax.
// Supplied execution retains the caller's existing SQL unit; this helper creates
// no transaction, graph mutation or independent completion boundary.
func PrepareTraversalBudget(ctx context.Context, execute func(context.Context, string, ...any) (pgconn.CommandTag, error), syntax *cypher.RegularQuery) error {
	return prepareTraversalBudget(ctx, execute, syntax, false)
}

// prepareTraversalBudget starts a fresh budget for open traversals and for finite compact searches.
func prepareTraversalBudget(ctx context.Context, execute func(context.Context, string, ...any) (pgconn.CommandTag, error), syntax *cypher.RegularQuery, budgetedCompact bool) error {
	if !budgetedCompact && !queryHasOpenTraversal(syntax) {
		return nil
	}

	token := fmt.Sprintf("%d/%d", time.Now().UnixNano(), traversalRequestSequence.Add(1))
	_, err := execute(ctx, initializeTraversalBudgetQuery, token)
	return err
}
