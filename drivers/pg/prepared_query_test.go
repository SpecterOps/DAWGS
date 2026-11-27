package pg

import (
	"context"
	"fmt"
	"testing"

	"github.com/specterops/dawgs/cypher/frontend"
	"github.com/specterops/dawgs/cypher/models/cypher"
	"github.com/specterops/dawgs/cypher/models/walk"
	"github.com/specterops/dawgs/drivers/pg/pgutil"
	"github.com/specterops/dawgs/graph"
	"github.com/specterops/dawgs/query"
	"github.com/stretchr/testify/require"
)

const (
	// preparedQueryTestCacheEntries retains both lossy controls while testing structural cache identity.
	preparedQueryTestCacheEntries = 8

	// preparedQueryTestGraphID isolates the compile-only fixture's graph scope.
	preparedQueryTestGraphID int32 = 7
)

// prepareASTQueryCase builds typed read or mutation controls without round-tripping through text.
func prepareASTQueryCase(t *testing.T, predicate graph.Criteria, mutation bool) PreparedQuery {
	t.Helper()

	builder := query.NewBuilder(nil)
	builder.Apply(query.Where(predicate), query.Returning(query.Node()))
	if mutation {
		builder.Apply(query.Updatef(func() graph.Criteria {
			return query.SetProperties(query.Node(), map[string]any{"marked": true})
		}))
	}

	syntax, err := builder.Build(false)
	require.NoError(t, err)
	original := cypher.Copy(syntax)
	prepared, err := PrepareQueryAST(syntax)
	require.NoError(t, err)
	require.Equal(t, original, syntax, "preparation must not modify caller syntax")
	require.Equal(t, mutation, prepared.IsMutation())
	return prepared
}

// TestPreparedQueryPreservesLossyASTSemantics covers warm/cold and reversed read/mutation collisions through the public entry point.
func TestPreparedQueryPreservesLossyASTSemantics(t *testing.T) {
	setOptimizedTranslationForTest(t, true)

	for _, mutation := range []bool{false, true} {
		for _, reverse := range []bool{false, true} {
			t.Run(fmt.Sprintf("mutation=%t/reverse=%t", mutation, reverse), func(t *testing.T) {
				var (
					first  = prepareASTQueryCase(t, query.KindIn(query.Node()), mutation)
					second = prepareASTQueryCase(t, query.And(), mutation)
					warm   = NewSchemaManagerWithOptions(nil, 0, DriverOptions{
						TranslationCacheEntries: preparedQueryTestCacheEntries,
					})
					cold   = NewSchemaManagerWithOptions(nil, 0, DriverOptions{})
					mapper = warm
				)
				require.Equal(t, first.Source(), second.Source())
				if reverse {
					first, second = second, first
				}

				firstSQL, err := warm.CompilePreparedQuery(context.Background(), first, preparedQueryTestGraphID, mapper)
				require.NoError(t, err)
				secondSQL, err := warm.CompilePreparedQuery(context.Background(), second, preparedQueryTestGraphID, mapper)
				require.NoError(t, err)
				coldSQL, err := cold.CompilePreparedQuery(context.Background(), second, preparedQueryTestGraphID, mapper)
				require.NoError(t, err)
				require.NotEqual(t, firstSQL.Statement, secondSQL.Statement)
				require.Equal(t, coldSQL, secondSQL)

				_, err = warm.CompilePreparedQuery(context.Background(), first, preparedQueryTestGraphID, mapper)
				require.NoError(t, err)
				require.Equal(t, int64(2), warm.compilationCache.Stats().Misses)
				require.Equal(t, int64(1), warm.compilationCache.Stats().Hits)
			})
		}
	}
}

// TestPreparedQueryTemplatesRebindParameters exercises same-shape read and mutation templates with different runtime IDs.
func TestPreparedQueryTemplatesRebindParameters(t *testing.T) {
	setOptimizedTranslationForTest(t, true)

	for _, mutation := range []bool{false, true} {
		t.Run(fmt.Sprint(mutation), func(t *testing.T) {
			var (
				first  = prepareASTQueryCase(t, query.Equals(query.NodeID(), graph.ID(1)), mutation)
				second = prepareASTQueryCase(t, query.Equals(query.NodeID(), graph.ID(2)), mutation)
				warm   = NewSchemaManagerWithOptions(nil, 0, DriverOptions{
					TranslationCacheEntries: preparedQueryTestCacheEntries,
				})
				cold   = NewSchemaManagerWithOptions(nil, 0, DriverOptions{})
				mapper = warm
			)
			require.Equal(t, first.Source(), second.Source())
			_, err := warm.CompilePreparedQuery(context.Background(), first, preparedQueryTestGraphID, mapper)
			require.NoError(t, err)
			rebound, err := warm.CompilePreparedQuery(context.Background(), second, preparedQueryTestGraphID, mapper)
			require.NoError(t, err)
			uncached, err := cold.CompilePreparedQuery(context.Background(), second, preparedQueryTestGraphID, mapper)
			require.NoError(t, err)
			require.Equal(t, uncached, rebound)
			require.Equal(t, int64(1), warm.compilationCache.Stats().Misses)
			require.Equal(t, int64(1), warm.compilationCache.Stats().Hits)

			// Routing must resolve the same canonical names as the compiler's bindings.
			parameters := second.Parameters()
			err = walk.Cypher(second.AST(), walk.NewSimpleVisitor(func(node cypher.SyntaxNode, _ walk.VisitorHandler) {
				if parameter, ok := node.(*cypher.Parameter); ok {
					require.Contains(t, parameters, parameter.Symbol)
					require.Equal(t, parameter.Value, parameters[parameter.Symbol])
				}
			}))
			require.NoError(t, err)
		})
	}
}

// TestPreparedQueryMatchesNativeCanonicalTemplates checks occurrence naming in
// node properties, filters and updates across the two typed entry points.
func TestPreparedQueryMatchesNativeCanonicalTemplates(t *testing.T) {
	setOptimizedTranslationForTest(t, true)

	for _, mutation := range []bool{false, true} {
		t.Run(fmt.Sprint(mutation), func(t *testing.T) {
			source := "MATCH (n {key: $shared, shade: $shade}) WHERE n.key = $shared"
			if mutation {
				source += " SET n.marked = $shared"
			}
			source += " RETURN n AS item SKIP 1 LIMIT 3"

			syntax, err := frontend.ParseCypher(frontend.NewContext(), source)
			require.NoError(t, err)

			bindings := map[string]any{"shared": "key", "shade": "blue"}
			require.NoError(t, walk.Cypher(syntax, walk.NewSimpleVisitor(func(node cypher.SyntaxNode, _ walk.VisitorHandler) {
				if parameter, ok := node.(*cypher.Parameter); ok {
					parameter.Value = bindings[parameter.Symbol]
				}
			})))
			original := cypher.Copy(syntax)

			native, err := prepareRegularQuery(syntax)
			require.NoError(t, err)
			canonical, err := native.translationQuery()
			require.NoError(t, err)
			prepared, err := PrepareQueryAST(syntax)
			require.NoError(t, err)
			require.Equal(t, original, syntax)
			require.Equal(t, canonical, prepared.AST())
			require.Equal(t, native.source, prepared.Source())
			require.Equal(t, native.parameters, prepared.Parameters())
			require.Equal(t, mutation, prepared.IsMutation())

			manager := NewSchemaManagerWithOptions(nil, 0, DriverOptions{
				TranslationCacheEntries: preparedQueryTestCacheEntries,
			})
			t.Cleanup(manager.Close)
			compiled, err := manager.compileRegularQuery(t.Context(), native, preparedQueryTestGraphID)
			require.NoError(t, err)
			actual, err := manager.CompilePreparedQuery(t.Context(), prepared, preparedQueryTestGraphID, manager)
			require.NoError(t, err)
			require.Equal(t, compiled.Statement, actual.Statement)
			require.Equal(t, compiled.Parameters, actual.Parameters)
			require.EqualValues(t, 1, manager.compilationCache.Stats().Hits)
		})
	}
}

// TestPrepareQueryASTReturnsNoPartialValue checks both traversal and rendering failures.
func TestPrepareQueryASTReturnsNoPartialValue(t *testing.T) {
	unwalkable, part := cypher.NewRegularQueryWithSingleQuery()
	part.AddReadingClause(nil)
	prepared, err := PrepareQueryAST(unwalkable)
	require.ErrorContains(t, err, "unable to negotiate cypher model type")
	require.Equal(t, PreparedQuery{}, prepared)

	unformattable, part := cypher.NewRegularQueryWithSingleQuery()
	part.NewProjection(false).Items = []cypher.Expression{cypher.NewProjectionItemWithExpr(cypher.NewLiteral(struct{}{}, false))}
	prepared, err = PrepareQueryAST(unformattable)
	require.ErrorContains(t, err, "unexpected expression type for string formatting")
	require.Equal(t, PreparedQuery{}, prepared)
}

// TestPreparedQueryRejectsMissingStateAndKeepsSyntaxPrivate protects zero values and immutable prepared structure.
func TestPreparedQueryRejectsMissingStateAndKeepsSyntaxPrivate(t *testing.T) {
	for _, missing := range []*cypher.RegularQuery{nil, {}} {
		prepared, err := PrepareQueryAST(missing)
		require.ErrorIs(t, err, ErrPreparedQueryRequired)
		require.Nil(t, prepared.AST())
	}

	var (
		manager  = NewSchemaManagerWithOptions(nil, 0, DriverOptions{})
		mapper   = manager
		prepared = prepareASTQueryCase(t, query.And(), false)
	)
	_, err := manager.CompilePreparedQuery(context.Background(), PreparedQuery{}, preparedQueryTestGraphID, mapper)
	require.ErrorIs(t, err, ErrPreparedQueryRequired)
	_, err = manager.CompilePreparedQuery(context.Background(), prepared, preparedQueryTestGraphID, nil)
	require.ErrorIs(t, err, ErrPreparedQueryMapperRequired)

	original, err := manager.CompilePreparedQuery(context.Background(), prepared, preparedQueryTestGraphID, mapper)
	require.NoError(t, err)
	exposed := prepared.AST()
	exposed.SingleQuery = nil
	copiedParameters := prepared.Parameters()
	copiedParameters["new"] = true

	repeated, err := manager.CompilePreparedQuery(context.Background(), prepared, preparedQueryTestGraphID, mapper)
	require.NoError(t, err)
	require.Equal(t, original, repeated)
	require.NotContains(t, prepared.Parameters(), "new")
}

// TestPreparedQueryExternalKindViewBypassesRetention prevents speculative kind IDs from entering shared SQL caches.
func TestPreparedQueryExternalKindViewBypassesRetention(t *testing.T) {
	setOptimizedTranslationForTest(t, true)

	var (
		kind    = graph.StringKind("PreparedKind")
		mapper  = pgutil.NewInMemoryKindMapper()
		manager = NewSchemaManagerWithOptions(nil, 0, DriverOptions{
			TranslationCacheEntries: preparedQueryTestCacheEntries,
		})
		prepared = prepareASTQueryCase(t, query.KindIn(query.Node(), kind), false)
	)
	mapper.Put(kind)
	first, err := manager.CompilePreparedQuery(context.Background(), prepared, preparedQueryTestGraphID, mapper)
	require.NoError(t, err)

	mapper.KindToID[kind] = 2
	second, err := manager.CompilePreparedQuery(context.Background(), prepared, preparedQueryTestGraphID, mapper)
	require.NoError(t, err)
	require.NotEqual(t, first.Statement, second.Statement)
	require.Zero(t, manager.compilationCache.Stats().Insertions)
}
