package pg

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/specterops/dawgs/cypher/frontend"
	"github.com/specterops/dawgs/cypher/models/cypher"
	"github.com/specterops/dawgs/graph"
	"github.com/specterops/dawgs/query"
	"github.com/stretchr/testify/require"
)

func TestPrepareRegularQueryUsesStableNamesAndDoesNotMutateBuilder(t *testing.T) {
	firstBuilder := query.NewBuilder(nil)
	firstBuilder.Apply(
		query.Where(query.Equals(query.NodeProperty("objectid"), graph.ID(1))),
		query.Returning(query.Node()),
	)

	first, err := firstBuilder.Build(false)
	require.NoError(t, err)

	firstPrepared, err := prepareRegularQuery(first)
	require.NoError(t, err)
	require.Same(t, first, firstPrepared.query)

	secondBuilder := query.NewBuilder(nil)
	secondBuilder.Apply(
		query.Where(query.Equals(query.NodeProperty("objectid"), graph.ID(2))),
		query.Returning(query.Node()),
	)

	second, err := secondBuilder.Build(false)
	require.NoError(t, err)

	secondPrepared, err := prepareRegularQuery(second)
	require.NoError(t, err)

	require.Equal(t, firstPrepared.source, secondPrepared.source)
	require.Equal(t, map[string]any{
		builderParameterPrefix + "0": graph.ID(1),
	}, firstPrepared.parameters)
	require.Equal(t, map[string]any{
		builderParameterPrefix + "0": graph.ID(2),
	}, secondPrepared.parameters)
	require.NotContains(t, firstPrepared.source, "1")
	require.NotContains(t, secondPrepared.source, "2")

	// Re-preparing the original builder query proves that preparation did not
	// leak request-local generated names into it.
	preparedAgain, err := prepareRegularQuery(first)
	require.NoError(t, err)
	require.Equal(t, firstPrepared.source, preparedAgain.source)
}

func TestPrepareRegularQueryRedactsLiteralsInSQLComments(t *testing.T) {
	builder := query.NewBuilder(nil)
	builder.Apply(query.Returning(query.Literal("sensitive-value")))

	regularQuery, err := builder.Build(false)
	require.NoError(t, err)
	prepared, err := prepareRegularQuery(regularQuery)
	require.NoError(t, err)
	require.Contains(t, prepared.source, "sensitive-value")
	require.NotContains(t, prepared.commentSource, "sensitive-value")
	require.Contains(t, prepared.commentSource, "$STRIPPED")

	commented := commentRegularQuery(prepared.commentSource, "select 1")
	require.NotContains(t, commented, "sensitive-value")
	require.Contains(t, commented, "$STRIPPED")
}

func TestBuilderPreparedQueriesShareTranslationCacheKey(t *testing.T) {
	cache := newTranslationCache(1)
	first := preparedRegularQuery{
		source: "MATCH (n) WHERE n.id = $__dawgs_builder_p0 RETURN n",
		parameters: map[string]any{
			builderParameterPrefix + "0": graph.ID(1),
		},
	}
	second := preparedRegularQuery{
		source: first.source,
		parameters: map[string]any{
			builderParameterPrefix + "0": graph.ID(2),
		},
	}
	key := cache.Key(first.source, 1, first.parameters)

	_, bindings, err := cache.GetOrBuild(key, first.parameters, cacheableCompilationBuild(
		"select @p0",
		map[string]any{
			"p0": uint64(1),
		},
		map[string]string{
			"p0": builderParameterPrefix + "0",
		},
	))
	require.NoError(t, err)
	require.Equal(t, map[string]any{
		"p0": uint64(1),
	}, bindings)

	builds := 0
	_, bindings, err = cache.GetOrBuild(cache.Key(second.source, 1, second.parameters), second.parameters, func() (string, translationCacheBuildResult, error) {
		builds++
		return "", translationCacheBuildResult{}, nil
	})
	require.NoError(t, err)
	require.Zero(t, builds)
	require.Equal(t, map[string]any{
		"p0": uint64(2),
	}, bindings)
}

func buildPreparedNodeLookup(t *testing.T, id graph.ID) preparedRegularQuery {
	t.Helper()
	builder := query.NewBuilder(nil)
	builder.Apply(
		query.Where(query.Equals(query.NodeProperty("objectid"), id)),
		query.Returning(query.Node()),
	)
	regularQuery, err := builder.Build(false)
	require.NoError(t, err)
	prepared, err := prepareRegularQuery(regularQuery)
	require.NoError(t, err)
	return prepared
}

// TestCompileRegularQueryCachesBuilderShapeAndRebindsValues checks that warm builder plans rebind the current request.
func TestCompileRegularQueryCachesBuilderShapeAndRebindsValues(t *testing.T) {
	setOptimizedTranslationForTest(t, true)
	manager := NewSchemaManagerWithOptions(nil, 0, DriverOptions{
		TranslationCacheEntries: 2,
	})
	first := buildPreparedNodeLookup(t, graph.ID(1))
	second := buildPreparedNodeLookup(t, graph.ID(2))

	firstCompiled, err := manager.compileRegularQuery(context.Background(), first, 7)
	require.NoError(t, err)
	secondCompiled, err := manager.compileRegularQuery(context.Background(), second, 7)
	require.NoError(t, err)

	require.Equal(t, firstCompiled.Statement, secondCompiled.Statement)
	require.NotEqual(t, firstCompiled.Parameters, secondCompiled.Parameters)
	require.Equal(t, map[string]any{
		"pi0": uint64(1),
	}, firstCompiled.Parameters)
	require.Equal(t, map[string]any{
		"pi0": uint64(2),
	}, secondCompiled.Parameters)
	stats := manager.compilationCache.Stats()
	require.Equal(t, int64(1), stats.Misses)
	require.Equal(t, int64(1), stats.Hits)
	require.Equal(t, int64(1), stats.Insertions)
}

// TestCompileRegularQuerySeparatesLossyFormattedASTs checks that syntax with the same rendered text keeps its typed cache identity.
func TestCompileRegularQuerySeparatesLossyFormattedASTs(t *testing.T) {
	for _, mutation := range []bool{false, true} {
		for _, reverse := range []bool{false, true} {
			t.Run(fmt.Sprintf("mutation=%t/reverse=%t", mutation, reverse), func(t *testing.T) {
				setOptimizedTranslationForTest(t, true)
				prepare := func(predicate graph.Criteria) preparedRegularQuery {
					builder := query.NewBuilder(nil)
					builder.Apply(query.Where(predicate), query.Returning(query.Node()))
					if mutation {
						builder.Apply(query.Updatef(func() graph.Criteria {
							return query.SetProperties(query.Node(), map[string]any{"marked": true})
						}))
					}
					return compilePreparedBuilderQuery(t, builder)
				}
				first, second := prepare(query.KindIn(query.Node())), prepare(query.And())
				require.Equal(t, first.source, second.source, "regression must exercise identical formatter output")
				if reverse {
					first, second = second, first
				}
				warm := NewSchemaManagerWithOptions(nil, 0, DriverOptions{TranslationCacheEntries: 8})
				cold := NewSchemaManagerWithOptions(nil, 0, DriverOptions{TranslationCacheEntries: 0})
				firstCompiled, err := warm.compileRegularQuery(context.Background(), first, 7)
				require.NoError(t, err)
				warmCompiled, err := warm.compileRegularQuery(context.Background(), second, 7)
				require.NoError(t, err)
				coldCompiled, err := cold.compileRegularQuery(context.Background(), second, 7)
				require.NoError(t, err)
				require.NotEqual(t, firstCompiled.Statement, coldCompiled.Statement, "the ASTs must have distinct SQL semantics")
				require.Equal(t, coldCompiled.Statement, warmCompiled.Statement)
				require.Equal(t, coldCompiled.Parameters, warmCompiled.Parameters)
				_, err = warm.compileRegularQuery(context.Background(), first, 7)
				require.NoError(t, err)
				require.Equal(t, int64(2), warm.compilationCache.Stats().Misses)
				require.Equal(t, int64(1), warm.compilationCache.Stats().Hits)
			})
		}
	}
}

// TestCompileRegularQuerySeparatesTextAndExclusiveKindASTs checks that text and typed exclusive kind filters retain their own SQL.
func TestCompileRegularQuerySeparatesTextAndExclusiveKindASTs(t *testing.T) {
	for _, reverse := range []bool{false, true} {
		t.Run(fmt.Sprint(reverse), func(t *testing.T) {
			setOptimizedTranslationForTest(t, true)
			kinds := graph.Kinds{graph.StringKind("A"), graph.StringKind("B")}
			builder := query.NewBuilder(nil)
			builder.Apply(query.Where(cypher.NewKindMatcher(query.Node(), kinds, true)), query.Returning(query.Node()))
			prepared := compilePreparedBuilderQuery(t, builder)
			manager := NewSchemaManagerWithOptions(nil, 0, DriverOptions{TranslationCacheEntries: 8})
			manager.kindCache.merge(map[graph.Kind]int16{kinds[0]: 1, kinds[1]: 2}, 0)
			compileBuilder := func() string {
				compiled, err := manager.compileRegularQuery(context.Background(), prepared, 7)
				require.NoError(t, err)
				require.Contains(t, compiled.Statement, "@>")
				require.Contains(t, compiled.Statement, "array [1, 2]")
				return compiled.Statement
			}
			compileText := func() string {
				compiled, err := manager.compileText(context.Background(), prepared.source, nil, 7)
				require.NoError(t, err)
				// Formatting now preserves the exclusive matcher's all-label
				// semantics; the text parser expresses it as two AND terms.
				require.Contains(t, compiled.Statement, " and ")
				require.NotContains(t, compiled.Statement, " or ")
				return compiled.Statement
			}
			first, second := compileBuilder, compileText
			if reverse {
				first, second = second, first
			}
			firstSQL, secondSQL := first(), second()
			require.NotEqual(t, firstSQL, secondSQL)
			require.Equal(t, firstSQL, first())
			require.Equal(t, secondSQL, second())
			require.Equal(t, int64(2), manager.compilationCache.Stats().Misses)
			require.Equal(t, int64(2), manager.compilationCache.Stats().Hits)
		})
	}
}

// cacheIdentityExternalKind is an external Kind may derive its spelling from state hidden behind methods.
// Such shapes compile normally but cannot reuse a structural cache identity.
type cacheIdentityExternalKind struct {
	// name is the external kind spelling used by the mapper.
	name string
}

func (s cacheIdentityExternalKind) String() string { return s.name }
func (s cacheIdentityExternalKind) Is(others ...graph.Kind) bool {
	for _, other := range others {
		if other.String() == s.name {
			return true
		}
	}
	return false
}

// TestCompileRegularQueryUnsupportedIdentityBypassesCache checks that an AST without a supported identity compiles without retention.
func TestCompileRegularQueryUnsupportedIdentityBypassesCache(t *testing.T) {
	setOptimizedTranslationForTest(t, true)
	kind := cacheIdentityExternalKind{name: "A"}
	builder := query.NewBuilder(nil)
	builder.Apply(query.Where(query.KindIn(query.Node(), kind)), query.Returning(query.Node()))
	prepared := compilePreparedBuilderQuery(t, builder)
	require.False(t, prepared.identity.valid)
	manager := NewSchemaManagerWithOptions(nil, 0, DriverOptions{TranslationCacheEntries: 8})
	manager.kindCache.merge(map[graph.Kind]int16{kind: 1}, 0)
	firstCompiled, err := manager.compileRegularQuery(context.Background(), prepared, 7)
	require.NoError(t, err)
	secondCompiled, err := manager.compileRegularQuery(context.Background(), prepared, 7)
	require.NoError(t, err)
	require.Equal(t, firstCompiled.Statement, secondCompiled.Statement)
	stats := manager.compilationCache.Stats()
	require.Equal(t, int64(2), stats.Bypasses)
	require.Zero(t, stats.Hits)
	require.Zero(t, stats.Misses)
	require.Zero(t, stats.Size)
}

func compilePreparedBuilderQuery(t *testing.T, builder *query.Builder) preparedRegularQuery {
	t.Helper()

	regularQuery, err := builder.Build(false)
	require.NoError(t, err)
	prepared, err := prepareRegularQuery(regularQuery)
	require.NoError(t, err)
	return prepared
}

// requireWarmBindingsMatchCold compiles one builder request to populate a cache,
// then verifies that a same-shape request receives the exact bindings it would
// have received from a fresh translation. This protects the complete builder
// preparation -> cache -> translation path rather than only cache internals.
func requireWarmBindingsMatchCold(t *testing.T, first, second preparedRegularQuery) {
	t.Helper()
	setOptimizedTranslationForTest(t, true)

	warmManager := NewSchemaManagerWithOptions(nil, 0, DriverOptions{
		TranslationCacheEntries: 8,
	})
	coldManager := NewSchemaManagerWithOptions(nil, 0, DriverOptions{
		TranslationCacheEntries: 0,
	})

	firstCompiled, err := warmManager.compileRegularQuery(context.Background(), first, 7)
	require.NoError(t, err)
	warmCompiled, err := warmManager.compileRegularQuery(context.Background(), second, 7)
	require.NoError(t, err)
	coldCompiled, err := coldManager.compileRegularQuery(context.Background(), second, 7)
	require.NoError(t, err)

	require.Equal(t, first.source, second.source)
	require.Equal(t, firstCompiled.Statement, warmCompiled.Statement)
	require.Equal(t, coldCompiled.Statement, warmCompiled.Statement)
	require.Equal(t, coldCompiled.Parameters, warmCompiled.Parameters)
	require.NotEqual(t, firstCompiled.Parameters, warmCompiled.Parameters, "a cache hit must not retain the first request's values")
	require.Equal(t, int64(1), warmManager.compilationCache.Stats().Misses)
	require.Equal(t, int64(1), warmManager.compilationCache.Stats().Hits)
}

func TestCompileRegularQueryWarmBindingsMatchColdForMultipleParameters(t *testing.T) {
	timestamp := time.Date(2026, 8, 26, 12, 0, 0, 0, time.UTC)
	testCases := []struct {
		name   string
		first  func() *query.Builder
		second func() *query.Builder
	}{
		{
			name: "nested scalar predicates preserve order",
			first: func() *query.Builder {
				builder := query.NewBuilder(nil)
				builder.Apply(query.Where(query.And(
					query.Equals(query.NodeProperty("id"), graph.ID(101)),
					query.Or(
						query.StringContains(query.NodeProperty("name"), "first-name"),
						query.GreaterThan(query.NodeProperty("rank"), int64(303)),
					),
					query.Equals(query.NodeProperty("enabled"), true),
				)), query.Returning(query.Node()))
				return builder
			},
			second: func() *query.Builder {
				builder := query.NewBuilder(nil)
				builder.Apply(query.Where(query.And(
					query.Equals(query.NodeProperty("id"), graph.ID(202)),
					query.Or(
						query.StringContains(query.NodeProperty("name"), "second-name"),
						query.GreaterThan(query.NodeProperty("rank"), int64(404)),
					),
					query.Equals(query.NodeProperty("enabled"), false),
				)), query.Returning(query.Node()))
				return builder
			},
		},
		{
			name: "ID collections and temporal values",
			first: func() *query.Builder {
				builder := query.NewBuilder(nil)
				builder.Apply(query.Where(query.And(
					query.InIDs(query.Node(), graph.ID(1), graph.ID(3)),
					query.Before(query.NodeProperty("seen"), timestamp),
				)), query.Returning(query.Node()))
				return builder
			},
			second: func() *query.Builder {
				builder := query.NewBuilder(nil)
				builder.Apply(query.Where(query.And(
					query.InIDs(query.Node(), graph.ID(2), graph.ID(4), graph.ID(6)),
					query.Before(query.NodeProperty("seen"), timestamp.Add(time.Hour)),
				)), query.Returning(query.Node()))
				return builder
			},
		},
		{
			name: "floating point values",
			first: func() *query.Builder {
				builder := query.NewBuilder(nil)
				builder.Apply(query.Where(query.Equals(query.NodeProperty("score"), 1.25)), query.Returning(query.Node()))
				return builder
			},
			second: func() *query.Builder {
				builder := query.NewBuilder(nil)
				builder.Apply(query.Where(query.Equals(query.NodeProperty("score"), 9.75)), query.Returning(query.Node()))
				return builder
			},
		},
		{
			name: "map properties",
			first: func() *query.Builder {
				builder := query.NewBuilder(nil)
				builder.Apply(query.Create(query.NodePattern(nil, query.Parameter(map[string]any{"name": "first", "rank": int64(1)}))))
				return builder
			},
			second: func() *query.Builder {
				builder := query.NewBuilder(nil)
				builder.Apply(query.Create(query.NodePattern(nil, query.Parameter(map[string]any{"name": "second", "rank": int64(2)}))))
				return builder
			},
		},
		{
			name: "set values and filter values",
			first: func() *query.Builder {
				builder := query.NewBuilder(nil)
				builder.Apply(
					query.Where(query.Equals(query.NodeProperty("id"), graph.ID(11))),
					query.Updatef(func() graph.Criteria { return query.SetProperties(query.Node(), map[string]any{"value": "first"}) }),
				)
				return builder
			},
			second: func() *query.Builder {
				builder := query.NewBuilder(nil)
				builder.Apply(
					query.Where(query.Equals(query.NodeProperty("id"), graph.ID(22))),
					query.Updatef(func() graph.Criteria { return query.SetProperties(query.Node(), map[string]any{"value": "second"}) }),
				)
				return builder
			},
		},
		{
			name: "relationship set values and filter values",
			first: func() *query.Builder {
				builder := query.NewBuilder(nil)
				builder.Apply(
					query.Where(query.InIDs(query.Relationship(), graph.ID(31))),
					query.Updatef(func() graph.Criteria {
						return query.SetProperties(query.Relationship(), map[string]any{"value": "first"})
					}),
				)
				return builder
			},
			second: func() *query.Builder {
				builder := query.NewBuilder(nil)
				builder.Apply(
					query.Where(query.InIDs(query.Relationship(), graph.ID(32))),
					query.Updatef(func() graph.Criteria {
						return query.SetProperties(query.Relationship(), map[string]any{"value": "second"})
					}),
				)
				return builder
			},
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			first := compilePreparedBuilderQuery(t, testCase.first())
			second := compilePreparedBuilderQuery(t, testCase.second())
			requireWarmBindingsMatchCold(t, first, second)
		})
	}
}

func TestCompileRegularQueryPartitionsParameterTypesAndStructuralLiterals(t *testing.T) {
	manager := NewSchemaManagerWithOptions(nil, 0, DriverOptions{
		TranslationCacheEntries: 8,
	})

	stringBuilder := query.NewBuilder(nil)
	stringBuilder.Apply(query.Where(query.Equals(query.NodeProperty("value"), "one")), query.Returning(query.Node()))
	stringQuery := compilePreparedBuilderQuery(t, stringBuilder)
	intBuilder := query.NewBuilder(nil)
	intBuilder.Apply(query.Where(query.Equals(query.NodeProperty("value"), int64(1))), query.Returning(query.Node()))
	intQuery := compilePreparedBuilderQuery(t, intBuilder)
	require.Equal(t, stringQuery.source, intQuery.source)
	require.NotEqual(t, manager.compilationCache.Key(stringQuery.source, 7, stringQuery.parameters), manager.compilationCache.Key(intQuery.source, 7, intQuery.parameters))

	limitOne := query.NewBuilder(nil)
	limitOne.Apply(query.Where(query.Equals(query.NodeProperty("value"), "one")), query.Limit(1), query.Returning(query.Node()))
	limitTwo := query.NewBuilder(nil)
	limitTwo.Apply(query.Where(query.Equals(query.NodeProperty("value"), "one")), query.Limit(2), query.Returning(query.Node()))
	limitOneQuery := compilePreparedBuilderQuery(t, limitOne)
	limitTwoQuery := compilePreparedBuilderQuery(t, limitTwo)
	require.NotEqual(t, limitOneQuery.source, limitTwoQuery.source)
	require.NotEqual(t, manager.compilationCache.Key(limitOneQuery.source, 7, limitOneQuery.parameters), manager.compilationCache.Key(limitTwoQuery.source, 7, limitTwoQuery.parameters))

	emptyIDs := map[string]any{"ids": []graph.ID{}}
	populatedIDs := map[string]any{"ids": []graph.ID{1, 2}}
	strings := map[string]any{"ids": []string{"1", "2"}}
	require.Equal(t, manager.compilationCache.Key("RETURN $ids", 7, emptyIDs), manager.compilationCache.Key("RETURN $ids", 7, populatedIDs))
	require.NotEqual(t, manager.compilationCache.Key("RETURN $ids", 7, populatedIDs), manager.compilationCache.Key("RETURN $ids", 7, strings))
}

func TestPrepareRegularQueryRenamesExplicitAndRepeatedParameterSymbols(t *testing.T) {
	build := func(value string) preparedRegularQuery {
		parameter := cypher.NewParameter(builderParameterPrefix+"99", value)
		builder := query.NewBuilder(nil)
		builder.Apply(
			query.Where(query.And(
				query.Equals(query.NodeProperty("first"), parameter),
				query.Equals(query.NodeProperty("second"), parameter),
			)),
			query.Returning(query.Node()),
		)
		return compilePreparedBuilderQuery(t, builder)
	}

	first := build("first")
	second := build("second")
	require.NotContains(t, first.source, builderParameterPrefix+"99")
	require.Equal(t, first.source, second.source)
	require.Equal(t, map[string]any{
		builderParameterPrefix + "0": "first",
		builderParameterPrefix + "1": "first",
	}, first.parameters)
	requireWarmBindingsMatchCold(t, first, second)
}

// TestCompileRegularQueryDisabledCacheDoesNotRetainTranslation checks that a zero-capacity cache retains no builder entries.
func TestCompileRegularQueryDisabledCacheDoesNotRetainTranslation(t *testing.T) {
	setOptimizedTranslationForTest(t, true)
	manager := NewSchemaManagerWithOptions(nil, 0, DriverOptions{
		TranslationCacheEntries: 0,
	})

	_, err := manager.compileRegularQuery(context.Background(), buildPreparedNodeLookup(t, graph.ID(1)), 7)
	require.NoError(t, err)
	_, err = manager.compileRegularQuery(context.Background(), buildPreparedNodeLookup(t, graph.ID(2)), 7)
	require.NoError(t, err)
	stats := manager.compilationCache.Stats()
	require.Zero(t, stats.Misses)
	require.Zero(t, stats.Size)
	require.Equal(t, int64(2), stats.Bypasses)
}

// TestCompileRegularQueryUnoptimizedBypassesAndPreservesWarmEntries checks warm builder cache reuse across an optimizer toggle.
func TestCompileRegularQueryUnoptimizedBypassesAndPreservesWarmEntries(t *testing.T) {
	setOptimizedTranslationForTest(t, true)
	manager := NewSchemaManagerWithOptions(nil, 0, DriverOptions{
		TranslationCacheEntries: 2,
	})

	first := buildPreparedNodeLookup(t, graph.ID(1))
	_, err := manager.compileRegularQuery(context.Background(), first, 7)
	require.NoError(t, err)
	warmStats := manager.compilationCache.Stats()

	setOptimizedTranslationForTest(t, false)
	_, err = manager.compileRegularQuery(context.Background(), buildPreparedNodeLookup(t, graph.ID(2)), 7)
	require.NoError(t, err)
	disabledStats := manager.compilationCache.Stats()
	require.Equal(t, warmStats.Hits, disabledStats.Hits)
	require.Equal(t, warmStats.Misses, disabledStats.Misses)
	require.Equal(t, warmStats.Insertions, disabledStats.Insertions)
	require.Equal(t, warmStats.Bypasses+1, disabledStats.Bypasses)
	require.Equal(t, warmStats.UnoptimizedCompilations+1, disabledStats.UnoptimizedCompilations)

	setOptimizedTranslationForTest(t, true)
	_, err = manager.compileRegularQuery(context.Background(), buildPreparedNodeLookup(t, graph.ID(3)), 7)
	require.NoError(t, err)
	require.Equal(t, warmStats.Hits+1, manager.compilationCache.Stats().Hits)
}

// TestCompileTextUnoptimizedBypassesCache checks compiler counters when text translation bypasses caching.
func TestCompileTextUnoptimizedBypassesCache(t *testing.T) {
	setOptimizedTranslationForTest(t, true)
	manager := NewSchemaManagerWithOptions(nil, 0, DriverOptions{
		TranslationCacheEntries: 2,
	})

	_, err := manager.compileText(context.Background(), "MATCH (n) RETURN n", nil, 7)
	require.NoError(t, err)
	warmStats := manager.compilationCache.Stats()

	setOptimizedTranslationForTest(t, false)
	_, err = manager.compileText(context.Background(), "MATCH (n) RETURN n", nil, 7)
	require.NoError(t, err)
	disabledStats := manager.compilationCache.Stats()
	require.Equal(t, warmStats.Hits, disabledStats.Hits)
	require.Equal(t, warmStats.Misses, disabledStats.Misses)
	require.Equal(t, warmStats.Bypasses+1, disabledStats.Bypasses)
	require.Equal(t, warmStats.UnoptimizedCompilations+1, disabledStats.UnoptimizedCompilations)
}

// TestCompileRegularQuerySeparatesIntegralFloatAndIntegerLiterals checks
// that warm queries retain their arithmetic operand types.
// Integral float literals previously formatted to the same builder text as
// their integer counterparts (`3.0` degraded to `3`), so cache preparation
// had to rely on the typed digest alone and the emitted SQL performed
// integer division. Prepared sources must keep the floating-point spelling,
// and warm compilation must never reuse the integer query's translation.
func TestCompileRegularQuerySeparatesIntegralFloatAndIntegerLiterals(t *testing.T) {
	setOptimizedTranslationForTest(t, true)

	parse := func(source string) preparedRegularQuery {
		regularQuery, err := frontend.ParseCypher(frontend.NewContext(), source)
		require.NoError(t, err)
		prepared, err := prepareRegularQuery(regularQuery)
		require.NoError(t, err)
		return prepared
	}

	floatDivision := parse("return 3.0 / 2.0 as a")
	integerDivision := parse("return 3 / 2 as a")
	require.Equal(t, "return 3.0 / 2.0 as a", floatDivision.source)
	require.NotEqual(t, floatDivision.source, integerDivision.source)
	require.NotEqual(t, floatDivision.identity, integerDivision.identity)

	warm := NewSchemaManagerWithOptions(nil, 0, DriverOptions{TranslationCacheEntries: 8})
	cold := NewSchemaManagerWithOptions(nil, 0, DriverOptions{TranslationCacheEntries: 0})

	floatCompiled, err := warm.compileRegularQuery(context.Background(), floatDivision, 7)
	require.NoError(t, err)
	require.Contains(t, floatCompiled.Statement, "3.0 / 2.0")

	// A warm cache holding the float query must not serve the integer query's
	// translation, and the integer query must not reuse the float entry.
	integerCompiled, err := warm.compileRegularQuery(context.Background(), integerDivision, 7)
	require.NoError(t, err)
	require.Contains(t, integerCompiled.Statement, "3 / 2")
	require.NotEqual(t, floatCompiled.Statement, integerCompiled.Statement)

	warmFloatCompiled, err := warm.compileRegularQuery(context.Background(), floatDivision, 7)
	require.NoError(t, err)
	coldFloatCompiled, err := cold.compileRegularQuery(context.Background(), floatDivision, 7)
	require.NoError(t, err)
	require.Equal(t, coldFloatCompiled.Statement, warmFloatCompiled.Statement)
	require.Empty(t, coldFloatCompiled.Parameters)
	require.Empty(t, warmFloatCompiled.Parameters)

	stats := warm.compilationCache.Stats()
	require.Equal(t, int64(2), stats.Misses)
	require.Equal(t, int64(1), stats.Hits)
}
