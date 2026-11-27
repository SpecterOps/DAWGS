package pg

import (
	"context"
	"maps"
	"strings"

	"github.com/specterops/dawgs/cypher/frontend"
	"github.com/specterops/dawgs/cypher/models/cypher"
	cypherFormat "github.com/specterops/dawgs/cypher/models/cypher/format"
	"github.com/specterops/dawgs/cypher/models/pgsql/translate"
	"github.com/specterops/dawgs/cypher/models/walk"
	"github.com/specterops/dawgs/query"
)

const (
	// builderParameterPrefix namespaces generated builder bindings without retaining caller values.
	builderParameterPrefix = "__dawgs_builder_p"

	// compactBuilderCachePolicySuffix separates snapshot-backed SQL from legacy builder entries.
	compactBuilderCachePolicySuffix = ":snapshot-owned-asp-v2"
)

// builderCommentNewlines keeps rendered Cypher comments confined to SQL comment lines.
var builderCommentNewlines = strings.NewReplacer("\r\n", "\n-- ", "\r", "\n-- ", "\n", "\n-- ")

// preparedRegularQuery holds a canonical view of a builder query. The source
// AST remains untouched on cache hits; cold compilation creates its own copy.
// Parameter values remain request-local and are never retained by the cache.
type preparedRegularQuery struct {
	query         *cypher.RegularQuery
	source        string
	commentSource string
	parameters    map[string]any
	identity      builderCacheIdentity
}

func prepareRegularQuery(regularQuery *cypher.RegularQuery) (preparedRegularQuery, error) {
	namer := query.NewParameterNamerWithPrefix(builderParameterPrefix)
	if err := walk.Cypher(regularQuery, namer); err != nil {
		return preparedRegularQuery{}, err
	} else if source, err := cypherFormat.RegularQueryWithParameterSequence(regularQuery, false, namer.Symbols); err != nil {
		return preparedRegularQuery{}, err
	} else if commentSource, err := cypherFormat.RegularQueryWithParameterSequence(regularQuery, true, namer.Symbols); err != nil {
		return preparedRegularQuery{}, err
	} else {
		return preparedRegularQuery{
			query:         regularQuery,
			source:        strings.TrimSpace(source),
			commentSource: strings.TrimSpace(commentSource),
			parameters:    namer.Parameters,
			identity:      builderIdentity(regularQuery),
		}, nil
	}
}

func (s preparedRegularQuery) translationQuery() (*cypher.RegularQuery, error) {
	owned := cypher.Copy(s.query)
	rewriter := query.NewParameterRewriterWithPrefix(builderParameterPrefix)
	if err := walk.Cypher(owned, rewriter); err != nil {
		return nil, err
	}

	return owned, nil
}

// compileText compiles parsed text against the manager's catalog with a text cache key.
func (s *SchemaManager) compileText(ctx context.Context, source string, parameters map[string]any, graphID int32) (CompiledQuery, error) {
	return s.compileWithMapperOptions(ctx, strings.TrimSpace(source), parameters, graphID, nil, func() (*cypher.RegularQuery, error) {
		return frontend.ParseCypher(frontend.NewContext(), source)
	}, s, compilationOptions{})
}

// compileRegularQuery compiles the native AST using its structural cache identity.
func (s *SchemaManager) compileRegularQuery(ctx context.Context, prepared preparedRegularQuery, graphID int32) (CompiledQuery, error) {
	return s.compileWithMapperOptions(ctx, prepared.source, prepared.parameters, graphID, &prepared.identity, prepared.translationQuery, s, compilationOptions{})
}

// compileWithMapperAndCompactSearch admits V2 when the executing builder owns its snapshot and query budget.
func (s *SchemaManager) compileWithMapperAndCompactSearch(ctx context.Context, source string, parameters map[string]any, graphID int32, identity *builderCacheIdentity, parse func() (*cypher.RegularQuery, error), mapper KindMapper, compactSearch bool) (CompiledQuery, error) {
	return s.compileWithMapperOptions(ctx, source, parameters, graphID, identity, parse, mapper, compilationOptions{
		compactSearch: compactSearch,
	})
}

// compilationOptions describes the execution and retention guarantees of the caller.
type compilationOptions struct {
	// compactSearch requires an execution owner with a stable snapshot and a query budget.
	compactSearch bool

	// forceUncached excludes unverified external metadata views from shared SQL retention.
	forceUncached bool
}

// compileWithMapperOptions renders SQL and obtains its bindings under the caller's cache policy.
func (s *SchemaManager) compileWithMapperOptions(ctx context.Context, source string, parameters map[string]any, graphID int32, identity *builderCacheIdentity, parse func() (*cypher.RegularQuery, error), mapper KindMapper, options compilationOptions) (CompiledQuery, error) {
	var (
		localMapper        = compilationKindMapper(mapper)
		translationCache   = s.compilationCacheProvider.TranslationCache()
		optimized          = OptimizedTranslationEnabled()
		translationOptions = translate.Options{
			OptimizerMode:                   translate.OptimizerDisabled,
			DisableBudgetedAllShortestPaths: !options.compactSearch,
		}
	)

	if optimized {
		translationOptions.OptimizerMode = translate.OptimizerEnabled
	}

	build := func() (string, translationCacheBuildResult, error) {
		if regularQuery, err := parse(); err != nil {
			return "", translationCacheBuildResult{}, err
		} else if translated, parameterSources, err := translate.TranslateWithOptionsAndParameterSources(ctx, regularQuery, mapper, parameters, graphID, translationOptions); err != nil {
			return "", translationCacheBuildResult{}, err
		} else if sqlQuery, err := translate.Translated(translated); err != nil {
			return "", translationCacheBuildResult{}, err
		} else {
			maps.Copy(translated.Parameters, sqlQuery.Parameters)

			if options.forceUncached || localMapper != nil && localMapper.bypassTranslations() {
				translated.HasMissingKinds = true
			}

			return sqlQuery.Statement, translationCacheBuildResult{
				hasMissingKinds:   translated.HasMissingKinds,
				parameters:        translated.Parameters,
				parameterSources:  parameterSources,
				literalParameters: sqlQuery.LiteralParameters,
			}, nil
		}
	}

	var (
		statement string
		bindings  map[string]any
		err       error
	)

	switch {
	case options.forceUncached || localMapper != nil && localMapper.bypassTranslations():
		statement, bindings, err = translationCache.buildUncached(build)

	case !optimized:
		statement, bindings, err = translationCache.BuildUnoptimized(build)

	case identity != nil && !identity.valid:
		translationCache.bypasses.Add(1)
		statement, bindings, err = translationCache.buildUncached(build)

	default:
		key := translationCache.Key(source, graphID, parameters)
		if options.compactSearch {
			key.policy += compactBuilderCachePolicySuffix
		}
		if identity != nil {
			key.builder = true
			key.builderDigest = identity.digest
		}

		statement, bindings, err = translationCache.GetOrBuildContext(ctx, key, parameters, build)
	}
	if err != nil {
		return CompiledQuery{}, err
	}

	return CompiledQuery{
		Statement:  statement,
		Parameters: bindings,
	}, nil
}

func commentRegularQuery(source, sql string) string {
	return "-- " + builderCommentNewlines.Replace(source) + "\n" + sql
}
