package pg

import (
	"fmt"

	"github.com/specterops/dawgs/cypher/models/cypher"
	"github.com/specterops/dawgs/cypher/models/pgsql/translate"
	"github.com/specterops/dawgs/graph"
)

// builderExecutionResult associates the returned graph rows with their cursor policy.
type builderExecutionResult struct {
	// result owns the rows and any execution failure.
	result graph.Result

	// compact selects the compact cursor and its close-error handling.
	compact bool
}

// executeBuilderQuery preserves the native typed entry point's graph-before-metadata timing.
// Syntax comes from the shared builder's owned Build output, with its structural identity intact.
func (s *transaction) executeBuilderQuery(syntax *cypher.RegularQuery, graphIDResolver func() (int32, error), allShortestPaths bool) (execution builderExecutionResult) {
	if s.compactSearch != nil {
		return builderExecutionResult{
			result: graph.NewErrorResult(fmt.Errorf("close the active compact-search result before executing another query")),
		}
	}

	prepared, err := prepareRegularQuery(syntax)
	if err != nil {
		return builderExecutionResult{
			result: graph.NewErrorResult(err),
		}
	}

	var compact bool
	if allShortestPaths && OptimizedTranslationEnabled() && (s.tx == nil || stableSnapshotIsolation(s.isolation)) {
		translationQuery, err := prepared.translationQuery()
		if err != nil {
			return builderExecutionResult{
				result: graph.NewErrorResult(err),
			}
		}
		compact = translate.UsesBudgetedAllShortestPaths(translationQuery)
	}
	if compact {
		if scope, err := s.beginCompactSearchQuery(); err != nil {
			return builderExecutionResult{
				result: graph.NewErrorResult(err),
			}
		} else if scope != nil {
			defer func() { execution.result = scope.wrapResult(execution.result) }()
		}
	}

	if graphID, err := graphIDResolver(); err != nil {
		return builderExecutionResult{
			result:  graph.NewErrorResult(err),
			compact: compact,
		}
	} else if err := s.beginTraversalBudgetForQuery(prepared.query, compact); err != nil {
		return builderExecutionResult{
			result:  graph.NewErrorResult(err),
			compact: compact,
		}
	} else if err := s.serviceKinds(); err != nil {
		return builderExecutionResult{
			result:  graph.NewErrorResult(err),
			compact: compact,
		}
	} else if compiled, err := s.schemaManager.compileWithMapperAndCompactSearch(s.ctx, prepared.source, prepared.parameters, graphID, &prepared.identity, prepared.translationQuery, s.kindMapper, compact); err != nil {
		return builderExecutionResult{
			result:  graph.NewErrorResult(err),
			compact: compact,
		}
	} else {
		s.invalidateTopologyRouteDecisions()
		return builderExecutionResult{
			result:  s.raw(commentRegularQuery(prepared.commentSource, compiled.Statement), compiled.Parameters),
			compact: compact,
		}
	}
}
