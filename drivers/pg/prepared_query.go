package pg

import (
	"context"
	"errors"
	"maps"
	"strings"

	"github.com/specterops/dawgs/cypher/frontend"
	"github.com/specterops/dawgs/cypher/models/cypher"
	cypherFormat "github.com/specterops/dawgs/cypher/models/cypher/format"
	"github.com/specterops/dawgs/cypher/models/walk"
	"github.com/specterops/dawgs/query"
)

var (
	// ErrPreparedQueryRequired rejects nil syntax and zero prepared-query values.
	ErrPreparedQueryRequired = errors.New("prepared query requires a non-nil syntax tree")

	// ErrPreparedQueryMapperRequired prevents compilation outside an explicit kind-mapping view.
	ErrPreparedQueryMapperRequired = errors.New("prepared query compilation requires a kind mapper")
)

// PreparedQuery owns typed builder syntax and its structural compilation identity.
// Preparation is entirely client-side: this is not a server-prepared SQL statement.
// Diagnostic source text is not an execution format: distinct ASTs may render
// identically. Parameter values are request-local and must remain unchanged while
// a prepared request is retained; compiler caches retain neither this object nor them.
type PreparedQuery struct {
	// prepared retains owned syntax, canonical parameter sequencing, and structural identity.
	prepared preparedRegularQuery

	// mutating records whether the owned syntax contains any updating clauses.
	mutating bool
}

// QueryMutates identifies updating clauses without rendering, SQL or kind assertion.
// Both text routing and typed preparation use this same syntax classification.
func QueryMutates(query *cypher.RegularQuery) bool {
	if query == nil || query.SingleQuery == nil {
		return false
	}
	if part := query.SingleQuery.SinglePartQuery; part != nil && len(part.UpdatingClauses) > 0 {
		return true
	}
	if multipart := query.SingleQuery.MultiPartQuery; multipart != nil {
		for _, part := range multipart.Parts {
			if part != nil && len(part.UpdatingClauses) > 0 {
				return true
			}
		}

		return multipart.SinglePartQuery != nil && len(multipart.SinglePartQuery.UpdatingClauses) > 0
	}

	return false
}

// PrepareQueryAST copies caller syntax and names its parameters once. Routing,
// diagnostic text and compilation all use the same canonical typed syntax.
func PrepareQueryAST(syntax *cypher.RegularQuery) (PreparedQuery, error) {
	if syntax == nil || syntax.SingleQuery == nil {
		return PreparedQuery{}, ErrPreparedQueryRequired
	}

	var (
		ownedQuery = cypher.Copy(syntax)
		rewriter   = query.NewParameterRewriterWithPrefix(builderParameterPrefix)
	)
	if err := walk.Cypher(ownedQuery, rewriter); err != nil {
		return PreparedQuery{}, err
	} else if source, err := cypherFormat.RegularQuery(ownedQuery, false); err != nil {
		return PreparedQuery{}, err
	} else {
		return PreparedQuery{
			prepared: preparedRegularQuery{
				query:      ownedQuery,
				source:     strings.TrimSpace(source),
				parameters: rewriter.Parameters,
				identity:   builderIdentity(ownedQuery),
			},
			mutating: QueryMutates(ownedQuery),
		}, nil
	}
}

// AST returns defensive routing syntax with canonical parameter names, or nil for a zero value.
func (s PreparedQuery) AST() *cypher.RegularQuery {
	return cypher.Copy(s.prepared.query)
}

// Source returns canonical diagnostic text, which must not replace typed execution.
func (s PreparedQuery) Source() string {
	return s.prepared.source
}

// Parameters returns a fresh parameter map while borrowing request-local values.
func (s PreparedQuery) Parameters() map[string]any {
	return maps.Clone(s.prepared.parameters)
}

// IsMutation exposes the owned syntax's update classification for read-only admission.
func (s PreparedQuery) IsMutation() bool {
	return s.mutating
}

// CompiledQuery couples SQL with the bindings negotiated for this request.
type CompiledQuery struct {
	// Statement contains SQL compiled from the supplied Cypher syntax.
	Statement string

	// Parameters contains request-local SQL bindings, never retained in the prepared object.
	Parameters map[string]any
}

// CompileTextQuery compiles text through the same kind-view and cache policy as
// prepared syntax. Caller bindings are borrowed only during this call. External
// metadata views bypass retention because their SQL catalog cannot be verified.
func (s *SchemaManager) CompileTextQuery(ctx context.Context, source string, parameters map[string]any, graphID int32, mapper KindMapper) (CompiledQuery, error) {
	if mapper == nil {
		return CompiledQuery{}, ErrPreparedQueryMapperRequired
	}

	return s.compileWithMapperOptions(ctx, strings.TrimSpace(source), parameters, graphID, nil,
		func() (*cypher.RegularQuery, error) {
			return frontend.ParseCypher(frontend.NewContext(), source)
		}, mapper, compilationOptions{
			forceUncached: !s.ownsKindMapper(mapper),
		})
}

// CompilePreparedQuery reuses community compilation and structural cache keys
// directly from prepared syntax. The mapper must represent the caller's current
// transaction/kind view; this method starts no SQL transaction and publishes no kinds.
// Unknown mapper implementations bypass retention because their uncommitted
// catalog state cannot be validated by the community cache.
func (s *SchemaManager) CompilePreparedQuery(ctx context.Context, prepared PreparedQuery, graphID int32, mapper KindMapper) (CompiledQuery, error) {
	if prepared.prepared.query == nil {
		return CompiledQuery{}, ErrPreparedQueryRequired
	}
	if mapper == nil {
		return CompiledQuery{}, ErrPreparedQueryMapperRequired
	}

	preparedQuery := prepared.prepared
	return s.compileWithMapperOptions(ctx, preparedQuery.source, preparedQuery.parameters, graphID,
		&preparedQuery.identity, func() (*cypher.RegularQuery, error) {
			return cypher.Copy(preparedQuery.query), nil
		}, mapper, compilationOptions{
			forceUncached: !s.ownsKindMapper(mapper),
		})
}
