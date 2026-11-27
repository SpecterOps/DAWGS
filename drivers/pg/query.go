package pg

import (
	"context"
	"errors"

	"github.com/specterops/dawgs/cypher/models/cypher"
	"github.com/specterops/dawgs/graph"
	"github.com/specterops/dawgs/query"
)

// liveQuery retains typed builder state and caller dispatch without a private transaction.
type liveQuery struct {
	// ctx bounds cursor delegates by their owning operation lifetime.
	ctx context.Context

	// execute sends the built syntax to the original caller's execution path.
	execute func(*cypher.RegularQuery, bool) builderExecutionResult

	// around retains the batch mutation runner through building, consumption and close.
	around func(func() error) error

	// queryBuilder owns criteria accumulated before lazy execution.
	queryBuilder *query.Builder

	// budgetedCompact selects the compact cursor for the most recent execution.
	budgetedCompact bool

	// retainResultError lets supplied execution observe failures when a result closes.
	retainResultError bool
}

// newLiveQuery binds a builder to its native transaction and lazy graph resolver.
func newLiveQuery(ctx context.Context, owner *transaction, graphIDResolver func() (int32, error)) liveQuery {
	return liveQuery{
		ctx: ctx,
		execute: func(syntax *cypher.RegularQuery, allShortestPaths bool) builderExecutionResult {
			return owner.executeBuilderQuery(syntax, graphIDResolver, allShortestPaths)
		},
		queryBuilder: query.NewBuilder(nil),
	}
}

// newSuppliedLiveQuery shares builder mechanics while retaining an optional caller-owned unit.
func newSuppliedLiveQuery(ctx context.Context, execute func(*cypher.RegularQuery) graph.Result, around func(func() error) error) liveQuery {
	return liveQuery{
		ctx: ctx,
		execute: func(syntax *cypher.RegularQuery, _ bool) builderExecutionResult {
			return builderExecutionResult{
				result: execute(syntax),
			}
		},
		around:            around,
		queryBuilder:      query.NewBuilder(nil),
		retainResultError: true,
	}
}

// NewNodeQuery constructs a lazy node builder that always uses supplied AST execution.
// Construction acquires no resources or metadata; the caller owns admission,
// graph selection, SQL and result lifetime. The builder never begins or commits SQL.
func NewNodeQuery(ctx context.Context, execute func(*cypher.RegularQuery) graph.Result) graph.NodeQuery {
	return &nodeQuery{
		liveQuery: newSuppliedLiveQuery(ctx, execute, nil),
	}
}

// NewRelationshipQuery constructs a lazy relationship builder with caller AST dispatch.
// Every operation, including shortest paths, updates and deletes, retains execute.
// Construction performs no SQL and the builder owns no independent commit unit.
func NewRelationshipQuery(ctx context.Context, execute func(*cypher.RegularQuery) graph.Result) graph.RelationshipQuery {
	return &relationshipQuery{
		liveQuery: newSuppliedLiveQuery(ctx, execute, nil),
	}
}

// runRegularQuery builds typed syntax without rendering it as an execution format.
func (s *liveQuery) runRegularQuery(allShortestPaths bool) graph.Result {
	s.budgetedCompact = false
	if syntax, err := s.queryBuilder.Build(allShortestPaths); err != nil {
		return graph.NewErrorResult(err)
	} else {
		execution := s.execute(syntax, allShortestPaths)
		s.budgetedCompact = execution.compact
		return execution.result
	}
}

// run retains the caller's optional unit until the result and delegate have finished.
func (s *liveQuery) run(allShortestPaths bool, delegate func(graph.Result) error, criteria []graph.Criteria) error {
	work := func() (operationErr error) {
		s.queryBuilder.Apply(criteria...)
		result := s.runRegularQuery(allShortestPaths)
		retainResultError := s.retainResultError || s.budgetedCompact
		defer func() {
			result.Close()
			if retainResultError {
				if err := result.Error(); err != nil && !errors.Is(operationErr, err) {
					operationErr = errors.Join(operationErr, err)
				}
			}
		}()

		if err := result.Error(); err != nil {
			return err
		}

		return delegate(result)
	}
	if s.around != nil {
		return s.around(work)
	}

	return work()
}

// Query builds and consumes one typed result through the original caller's execution.
func (s *liveQuery) Query(delegate func(graph.Result) error, finalCriteria ...graph.Criteria) error {
	return s.run(false, delegate, finalCriteria)
}

// QueryAllShortestPaths preserves the typed all-shortest path marker through execution.
func (s *liveQuery) QueryAllShortestPaths(delegate func(graph.Result) error, finalCriteria ...graph.Criteria) error {
	return s.run(true, delegate, finalCriteria)
}

// exec closes mutation results before returning their terminal execution error.
func (s *liveQuery) exec(finalCriteria ...graph.Criteria) error {
	return s.Query(func(result graph.Result) error {
		return result.Error()
	}, finalCriteria...)
}
