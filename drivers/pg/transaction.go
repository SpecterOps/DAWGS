package pg

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/specterops/dawgs/cypher/models/cypher"
	"github.com/specterops/dawgs/cypher/models/pgsql/translate"
	"github.com/specterops/dawgs/cypher/models/walk"
	"github.com/specterops/dawgs/drivers/pg/model"
	"github.com/specterops/dawgs/graph"
	"github.com/specterops/dawgs/util/size"
)

// compactSnapshotUnavailablePolicySuffix isolates legacy SQL when the caller owns a mutable snapshot.
const compactSnapshotUnavailablePolicySuffix = ":compact-stable-snapshot-unavailable"

// driver is the common execution surface implemented by pooled connections and explicit pgx transactions.
type driver interface {
	// Exec executes a statement and returns its PostgreSQL command tag.
	Exec(ctx context.Context, sql string, arguments ...any) (commandTag pgconn.CommandTag, err error)

	// Query executes a statement and returns its streaming row set.
	Query(ctx context.Context, sql string, arguments ...any) (pgx.Rows, error)

	// QueryRow executes a statement whose first row is consumed through pgx.Row.
	QueryRow(ctx context.Context, sql string, arguments ...any) pgx.Row

	// SendBatch pipelines every queued statement through one protocol roundtrip.
	SendBatch(ctx context.Context, batch *pgx.Batch) pgx.BatchResults
}

// inspectingDriver records SQL and arguments before delegating execution to a connection or transaction.
type inspectingDriver struct {
	// upstreamDriver receives each operation after its SQL and arguments have been inspected.
	upstreamDriver driver
}

// Exec inspects and forwards a non-row SQL statement to the wrapped executor.
func (s inspectingDriver) Exec(ctx context.Context, sql string, arguments ...any) (commandTag pgconn.CommandTag, err error) {
	inspector().Inspect(sql, arguments)
	return s.upstreamDriver.Exec(ctx, sql, arguments...)
}

// Query inspects and forwards a row-producing SQL statement to the wrapped executor.
func (s inspectingDriver) Query(ctx context.Context, sql string, arguments ...any) (pgx.Rows, error) {
	inspector().Inspect(sql, arguments)
	return s.upstreamDriver.Query(ctx, sql, arguments...)
}

// QueryRow inspects and forwards a single-row SQL statement to the wrapped executor.
func (s inspectingDriver) QueryRow(ctx context.Context, sql string, arguments ...any) pgx.Row {
	inspector().Inspect(sql, arguments)
	return s.upstreamDriver.QueryRow(ctx, sql, arguments...)
}

// SendBatch inspects every queued statement and forwards the batch for one
// pipelined roundtrip.
func (s inspectingDriver) SendBatch(ctx context.Context, batch *pgx.Batch) pgx.BatchResults {
	for _, queued := range batch.QueuedQueries {
		inspector().Inspect(queued.SQL, queued.Arguments)
	}
	return s.upstreamDriver.SendBatch(ctx, batch)
}

// transaction binds query execution, schema resolution, and an optional pgx transaction to one graph operation context.
type transaction struct {
	// schemaManager resolves target graphs, kind identifiers, and cached Cypher translations.
	schemaManager *SchemaManager

	// kindMapper retains transaction-local kind assertions until a successful commit.
	kindMapper *transactionKindMapper

	// kindMetadataCompleted prevents cleanup or repeated completion from changing the first SQL receipt.
	kindMetadataCompleted bool

	// commitCalled prevents an explicit graph commit and delegate completion from repeating one SQL unit.
	commitCalled bool

	// commitErr preserves this unit's first SQL completion error.
	commitErr error

	// translationCache is selected for the physical connection leased by this
	// transaction. Nil deliberately bypasses translation retention.
	translationCache CypherTranslationCache

	// queryExecMode selects the pgx execution protocol supplied with each query.
	queryExecMode pgx.QueryExecMode

	// queryResultsFormat selects the pgx wire format requested for returned columns.
	queryResultsFormat pgx.QueryResultFormats

	// ctx scopes all work performed by the graph transaction.
	ctx context.Context

	// conn is the acquired pooled connection underlying this transaction wrapper.
	conn *pgxpool.Conn

	// tx is the optional explicit PostgreSQL transaction used for transactional operations.
	tx pgx.Tx

	// isolation is the PostgreSQL snapshot level selected for this transaction.
	isolation pgx.TxIsoLevel

	// graphTarget retains lazy explicit selection and a resolved graph definition.
	graphTarget GraphTarget

	// topologyRouteDecisions is transaction-owned shadow routing state. It is
	// allocated only after an explicit stable-snapshot transaction begins.
	topologyRouteDecisions *topologyRouteDecisionCache

	// multipartSequence namespaces temporary boundary relations within this transaction.
	multipartSequence uint64

	// stagedError prevents publishing earlier stages after a later failure.
	stagedError error

	// traversalLimits owns operation overrides and any autocommit settings requiring restoration.
	traversalLimits traversalLimitScope

	// compactSearch owns a stable snapshot for one otherwise-autocommit compact query.
	compactSearch *compactSearchQueryScope
}

// newTransactionWrapper configures a graph transaction and optionally begins an explicit PostgreSQL transaction.
func newTransactionWrapper(ctx context.Context, conn *pgxpool.Conn, schemaManager *SchemaManager, cfg *Config, allocateTransaction bool) (*transaction, error) {
	var physicalConnection *pgx.Conn
	if conn != nil {
		physicalConnection = conn.Conn()
	}

	wrapper := &transaction{
		schemaManager:      schemaManager,
		translationCache:   schemaManager.cypherTranslationCacheForConnection(physicalConnection),
		queryExecMode:      cfg.QueryExecMode,
		queryResultsFormat: cfg.QueryResultFormats,
		ctx:                ctx,
		conn:               conn,
		isolation:          cfg.Options.IsoLevel,
		traversalLimits: traversalLimitScope{
			limits: schemaManager.traversalLimits,
		},
	}

	wrapper.kindMapper = &transactionKindMapper{
		source: metadataTransaction{
			transaction: wrapper,
		},
		snapshot: schemaManager.kindCache.current.Load(),
	}
	if !cfg.skipKindRefresh {
		if err := wrapper.serviceKinds(); err != nil {
			return nil, err
		}
	}
	if allocateTransaction {
		if pgxTx, err := conn.BeginTx(ctx, cfg.Options); err != nil {
			return nil, err
		} else {
			wrapper.setSQLTransaction(pgxTx)
		}
	}
	if wrapper.tx != nil && stableSnapshotIsolation(wrapper.isolation) {
		wrapper.topologyRouteDecisions = newTopologyRouteDecisionCache()
	}

	if err := wrapper.traversalLimits.apply(ctx, wrapper.driver(), wrapper.tx != nil); err != nil {
		wrapper.Close()
		return nil, err
	}

	return wrapper, nil
}

// driver returns an inspected executor backed by the active transaction or, when absent, the pooled connection.
func (s *transaction) driver() driver {
	if s.tx != nil {
		return inspectingDriver{
			upstreamDriver: s.tx,
		}
	}

	return inspectingDriver{
		upstreamDriver: s.conn,
	}
}

// GraphQueryMemoryLimit returns the memory limit applied to graph query processing.
func (s *transaction) GraphQueryMemoryLimit() size.Size {
	return s.schemaManager.graphQueryMemoryLimit
}

// WithGraph selects schema as the target graph for subsequent operations.
func (s *transaction) WithGraph(schema graph.Graph) graph.Transaction {
	s.graphTarget.Set(schema)

	return s
}

// Close rolls back an active transaction and restores overridden autocommit settings.
// A connection whose settings cannot be restored is closed before its lease is released.
func (s *transaction) Close() {
	if s.compactSearch != nil {
		s.compactSearch.closeResult(false)
	}

	s.invalidateTopologyRouteDecisions()
	if s.tx != nil {
		cleanup, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		_ = s.tx.Rollback(cleanup)
		cancel()
		s.tx = nil
	}
	s.completeKindMetadata(CommitRejected)

	if err := s.traversalLimits.restore(s.ctx, s.driver()); err != nil {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(s.ctx), traversalLimitCleanupTimeout)
		defer cancel()

		var closeError error
		if s.conn != nil {
			closeError = s.conn.Conn().Close(ctx)
		}

		slog.ErrorContext(s.ctx, "Failed to restore PostgreSQL traversal limits; connection discarded", "error", errors.Join(err, closeError))
	}
}

// getTargetGraph resolves the explicitly selected graph or falls back to the
// driver's default graph.
func (s *transaction) getTargetGraph() (model.Graph, error) {
	return s.graphTarget.Resolve(s.schemaManager.DefaultGraph, func(schema graph.Graph) (model.Graph, error) {
		return s.schemaManager.SelectGraph(s, schema.Name)
	})
}

// targetGraphID resolves the database ID of the transaction's explicit or default graph target.
func (s *transaction) targetGraphID() (int32, error) {
	if graphTarget, err := s.getTargetGraph(); err != nil {
		return 0, err
	} else {
		return graphTarget.ID, nil
	}
}

// CreateNode inserts a node with properties and kinds into the target graph.
func (s *transaction) CreateNode(properties *graph.Properties, kinds ...graph.Kind) (*graph.Node, error) {
	s.invalidateTopologyRouteDecisions()
	if err := s.serviceKinds(); err != nil {
		return nil, err
	} else if target, err := s.getTargetGraph(); err != nil {
		return nil, err
	} else {
		return InsertNode(s.ctx, target.ID, s.kindMapper, s.raw, properties, kinds...)
	}
}

// UpdateNode applies a node's pending kind and property changes to the target graph.
func (s *transaction) UpdateNode(node *graph.Node) error {
	s.invalidateTopologyRouteDecisions()
	return ApplyNodeUpdates(s.Nodes(), node)
}

// Nodes creates a lazy node builder retaining this transaction's execution.
func (s *transaction) Nodes() graph.NodeQuery {
	return &nodeQuery{
		liveQuery: newLiveQuery(s.ctx, s, s.targetGraphID),
	}
}

// CreateRelationshipByIDs inserts a relationship with the supplied endpoints, kind and properties.
func (s *transaction) CreateRelationshipByIDs(startNodeID, endNodeID graph.ID, kind graph.Kind, properties *graph.Properties) (*graph.Relationship, error) {
	s.invalidateTopologyRouteDecisions()
	if err := s.serviceKinds(); err != nil {
		return nil, err
	} else if target, err := s.getTargetGraph(); err != nil {
		return nil, err
	} else {
		return InsertRelationship(s.ctx, target.ID, s.kindMapper, s.raw, startNodeID, endNodeID, kind, properties)
	}
}

// UpdateRelationship preserves native property-only updates without graph or metadata lookup.
func (s *transaction) UpdateRelationship(relationship *graph.Relationship) error {
	s.invalidateTopologyRouteDecisions()
	return UpdateRelationshipProperties(s.ctx, s.driver().Exec, relationship)
}

// Relationships creates a lazy relationship builder retaining this transaction's execution.
func (s *transaction) Relationships() graph.RelationshipQuery {
	return &relationshipQuery{
		liveQuery: newLiveQuery(s.ctx, s, s.targetGraphID),
	}
}

// query executes SQL with the transaction's configured execution mode and
// result format, adding named parameters when present.
func (s *transaction) query(query string, parameters map[string]any) (pgx.Rows, error) {
	queryArgs := []any{s.queryExecMode, s.queryResultsFormat}

	if len(parameters) > 0 {
		queryArgs = append(queryArgs, pgx.NamedArgs(parameters))
	}

	return s.driver().Query(s.ctx, query, queryArgs...)
}

// Query parses and translates Cypher through the schema caches, returning translation failures as graph results.
func (s *transaction) Query(query string, parameters map[string]any) (result graph.Result) {
	if s.compactSearch != nil {
		return graph.NewErrorResult(fmt.Errorf("close the active compact-search result before executing another query"))
	}

	profile := SQLGenerationProfile{
		QueryClass: sqlGenerationQueryClass(query),
	}
	parseStarted := time.Now()
	parsedQuery, _, err := s.schemaManager.parseCache.Parse(query)
	profile.Parse = time.Since(parseStarted)
	if err != nil {
		s.recordSQLGenerationProfile(profile)
		return graph.NewErrorResult(err)
	}
	if QueryMutates(parsedQuery) {
		s.invalidateTopologyRouteDecisions()
	}
	// A query-owned snapshot must not independently authorize experimental
	// policies that the caller's original isolation did not permit.
	var (
		policyIsolation        = s.isolation
		budgetedCompact        = translate.UsesBudgetedAllShortestPaths(parsedQuery)
		disableBudgetedCompact = budgetedCompact && s.tx != nil && !stableSnapshotIsolation(s.isolation)
	)

	if budgetedCompact && !disableBudgetedCompact {
		scope, scopeErr := s.beginCompactSearchQuery()
		if scopeErr != nil {
			return graph.NewErrorResult(scopeErr)
		}
		if scope != nil {
			defer func() { result = scope.wrapResult(result) }()
		}
	}
	if s.kindMapper != nil {
		if err := s.serviceKinds(); err != nil {
			return graph.NewErrorResult(err)
		}
	}
	if err := s.beginTraversalBudgetForQuery(parsedQuery, budgetedCompact && !disableBudgetedCompact); err != nil {
		return graph.NewErrorResult(err)
	}

	graphStarted := time.Now()
	graphTarget, err := s.getTargetGraph()
	profile.Graph = time.Since(graphStarted)
	if err != nil {
		s.recordSQLGenerationProfile(profile)
		return graph.NewErrorResult(err)
	}

	policyStarted := time.Now()
	if profile.QueryClass == sqlGenerationClassShortestPath && queryHasShortestPath(parsedQuery) {
		if provider, ok := s.schemaManager.translationCacheProvider.(StableSnapshotTraversalWorkspaceProvider); ok {
			if err := provider.EnsureStableSnapshotTraversalWorkspaces(s.ctx, s.conn); err != nil {
				s.recordSQLGenerationProfile(profile)
				return graph.NewErrorResult(err)
			}
		}
	}
	if QueryNeedsStages(parsedQuery) {
		return s.queryMultipart(parsedQuery, parameters, graphTarget.ID, profile)
	}

	shape := TraversalShape{}
	if s.schemaManager.shouldClassifyTraversal() {
		shape, _ = s.schemaManager.classifyTraversalShape(query, parsedQuery)
	}
	policy, policyIdentity := s.schemaManager.effectiveTraversalPolicyForShape(query, shape, policyIsolation)
	topologyPolicy, topologyPolicyIdentity := s.schemaManager.topologyFixedSuffixPolicyForShape(shape, policyIsolation)
	if disableBudgetedCompact {
		policyIdentity += compactSnapshotUnavailablePolicySuffix
		topologyPolicyIdentity += compactSnapshotUnavailablePolicySuffix
	}
	topologyEstimatorVersion := ""
	maximumEdgeToNodeRatioPerMille := int64(0)
	if topologyPolicy.enabled() {
		topologyEstimatorVersion = topologyPolicy.compiledManifest.TopologyEstimatorVersion
		maximumEdgeToNodeRatioPerMille = topologyPolicy.compiledManifest.TopologyThresholds["maximum_edge_to_node_ratio_per_mille"]
	}
	topologyCandidate := s.topologyRouteDecision(graphTarget.ID, shape, parameters, topologyPolicyIdentity, topologyEstimatorVersion, maximumEdgeToNodeRatioPerMille, topologyPolicy.enabled(), topologyPolicy.EnableTopologyFixedSuffixFirstUse)
	profile.Policy = time.Since(policyStarted)
	if topologyCandidate {
		policy = topologyPolicy
		policyIdentity = topologyPolicyIdentity
	}
	s.schemaManager.observeTraversalStrategySelection(query, shape, policy)
	buildTranslation := func(activePolicy TraversalPolicy) func() (translate.Result, string, error) {
		return func() (translate.Result, string, error) {
			var translated translate.Result
			var translateErr error
			translateStarted := time.Now()
			if activePolicy.enabled() {
				if options, optionsErr := activePolicy.productionOptionsForShape(query, shape); optionsErr != nil {
					return translate.Result{}, "", optionsErr
				} else {
					translated, translateErr = translate.TranslateWithProductionOptions(s.ctx, parsedQuery, s.effectiveKindMapper(), parameters, graphTarget.ID, options)
				}
			} else {
				options := translate.DefaultOptions()
				options.DisableBudgetedAllShortestPaths = disableBudgetedCompact
				translated, translateErr = translate.TranslateWithOptions(s.ctx, parsedQuery, s.effectiveKindMapper(), parameters, graphTarget.ID, options)
			}
			profile.Translate += time.Since(translateStarted)
			if translateErr != nil {
				return translate.Result{}, "", translateErr
			}
			if s.kindMapper != nil && s.kindMapper.bypassTranslations() {
				translated.HasMissingKinds = true
			}
			formatStarted := time.Now()
			formatted, formatErr := translate.Translated(translated)
			profile.Format += time.Since(formatStarted)
			if formatErr == nil && activePolicy.enabled() && activePolicy.compiledManifest.Version == 2 {
				if anchorErr := validateTraversalPromotionSQLAnchor(activePolicy.compiledManifest, formatted.Statement); anchorErr != nil {
					return translate.Result{}, "", anchorErr
				}
			}
			maps.Copy(translated.Parameters, formatted.Parameters)
			translated.LiteralParameters = formatted.LiteralParameters
			return translated, formatted.Statement, formatErr
		}
	}
	translateCached := func(activePolicy TraversalPolicy, identity string) (string, map[string]any, error) {
		builder := buildTranslation(activePolicy)
		if s.translationCache == nil || (s.kindMapper != nil && s.kindMapper.bypassTranslations()) {
			translated, formatted, err := builder()
			if err != nil {
				return "", nil, err
			}

			return formatted, translated.Parameters, nil
		}

		return s.translationCache.TranslateWithPolicy(query, graphTarget.ID, parameters, identity, builder)
	}
	if topologyCandidate {
		cacheStarted := time.Now()
		candidateSQL, candidateParameters, candidateErr := translateCached(policy, policyIdentity)
		if candidateErr != nil {
			profile.Cache = time.Since(cacheStarted)
			s.recordSQLGenerationProfile(profile)
			return graph.NewErrorResult(candidateErr)
		}

		fallbackSQL, fallbackParameters, fallbackErr := translateCached(TraversalPolicy{}, policyIdentity+"-fallback")
		profile.Cache = time.Since(cacheStarted)
		if fallbackErr != nil {
			s.recordSQLGenerationProfile(profile)
			return graph.NewErrorResult(fallbackErr)
		}

		dispatchStarted := time.Now()
		result := s.RawSuffixReverseRetry(candidateSQL, fallbackSQL, candidateParameters, fallbackParameters, SuffixReverseRetryLimits{
			OutputRows:  policy.compiledManifest.Caps["output_row_limit"],
			OutputBytes: policy.compiledManifest.Caps["output_bytes_limit"],
		})
		profile.Dispatch = time.Since(dispatchStarted)
		s.recordSQLGenerationProfile(profile)
		return result
	}

	buildCurrentTranslation := buildTranslation(policy)

	var sqlQuery string
	var translatedParameters map[string]any
	cacheStarted := time.Now()
	if s.translationCache == nil || (s.kindMapper != nil && s.kindMapper.bypassTranslations()) {
		translated, translatedSQL, translateErr := buildCurrentTranslation()
		if translateErr != nil {
			profile.Cache = time.Since(cacheStarted)
			s.recordSQLGenerationProfile(profile)
			return graph.NewErrorResult(translateErr)
		}

		sqlQuery, translatedParameters = translatedSQL, translated.Parameters
	} else {
		var translateErr error
		sqlQuery, translatedParameters, translateErr = s.translationCache.TranslateWithPolicy(query, graphTarget.ID, parameters, policyIdentity, buildCurrentTranslation)
		if translateErr != nil {
			profile.Cache = time.Since(cacheStarted)
			s.recordSQLGenerationProfile(profile)
			return graph.NewErrorResult(translateErr)
		}
	}
	profile.Cache = time.Since(cacheStarted)
	dispatchStarted := time.Now()
	result = s.raw(sqlQuery, translatedParameters)
	profile.Dispatch = time.Since(dispatchStarted)
	s.recordSQLGenerationProfile(profile)
	return result
}

// recordSQLGenerationProfile sends generation timing to an optional connection collector.
func (s *transaction) recordSQLGenerationProfile(profile SQLGenerationProfile) {
	if collector, ok := s.schemaManager.translationCacheProvider.(SQLGenerationProfileCollector); ok {
		collector.RecordSQLGenerationProfile(profile)
	}
}

const (
	// sqlGenerationClassShortestPath identifies shortest-path profile timings.
	sqlGenerationClassShortestPath = "shortest_path"

	// sqlGenerationClassOther identifies profile timings outside the shortest-path class.
	sqlGenerationClassOther = "other"
)

// sqlGenerationQueryClass groups a query for low-cardinality generation timing telemetry.
func sqlGenerationQueryClass(query string) string {
	if strings.Contains(strings.ToLower(query), "shortestpath") {
		return sqlGenerationClassShortestPath
	}
	return sqlGenerationClassOther
}

// cypherMayMutate conservatively detects mutation clauses that invalidate route observations.
func cypherMayMutate(value string) bool {
	lower := strings.ToLower(value)
	for _, keyword := range []string{" create ", " merge ", " delete ", " detach delete ", " set ", " remove "} {
		if strings.Contains(" "+lower+" ", keyword) {
			return true
		}
	}
	return false
}

// Raw executes PostgreSQL SQL directly after invalidating topology route observations.
func (s *transaction) Raw(query string, parameters map[string]any) graph.Result {
	s.invalidateTopologyRouteDecisions()
	if err := s.serviceKinds(); err != nil {
		return graph.NewErrorResult(err)
	}

	return s.raw(query, parameters)
}

// raw executes PostgreSQL SQL without changing transaction routing state.
func (s *transaction) raw(query string, parameters map[string]any) graph.Result {

	if rows, err := s.query(query, parameters); err != nil {
		return graph.NewErrorResult(err)
	} else {
		return NewResult(s.ctx, rows, s.kindMapper)
	}
}

// Commit invalidates route observations and commits the active PostgreSQL transaction.
func (s *transaction) Commit() error {
	if s.compactSearch != nil {
		return fmt.Errorf("consume or close the active compact-search result before committing")
	}

	s.invalidateTopologyRouteDecisions()
	if s.commitCalled {
		return s.commitErr
	}
	if s.stagedError != nil {
		return s.stagedError
	}
	if s.tx != nil {
		s.commitCalled = true
		s.commitErr = s.tx.Commit(s.ctx)
		s.completeKindMetadata(classifySQLCommit(s.commitErr))
		return s.commitErr
	}

	return nil
}

// setSQLTransaction attaches an already-begun SQL unit and gives its metadata a fresh completion owner.
func (s *transaction) setSQLTransaction(tx pgx.Tx) {
	s.tx = tx
	s.kindMetadataCompleted = false
	s.commitCalled, s.commitErr = false, nil
}

// completeKindMetadata applies one actual SQL receipt per ordinary SQL unit.
// Batch begin paths reset ownership before their next SQL transaction starts.
func (s *transaction) completeKindMetadata(outcome CommitOutcome) {
	if !s.kindMetadataCompleted {
		s.kindMetadataCompleted = true
		s.kindMapper.completeSQL(outcome)
	}
}

func (s *transaction) effectiveKindMapper() KindMapper {
	if s.kindMapper != nil {
		return s.kindMapper
	}
	return s.schemaManager
}

// queryHasShortestPath checks for actual path patterns before initializing traversal workspaces.
func queryHasShortestPath(parsed *cypher.RegularQuery) bool {
	if parsed == nil || parsed.SingleQuery == nil {
		return false
	}
	has := func(clauses []*cypher.ReadingClause) bool {
		for _, clause := range clauses {
			if clause != nil && clause.Match != nil {
				for _, pattern := range clause.Match.Pattern {
					if pattern != nil && (pattern.ShortestPathPattern || pattern.AllShortestPathsPattern) {
						return true
					}
				}
			}
		}
		return false
	}
	if part := parsed.SingleQuery.SinglePartQuery; part != nil && has(part.ReadingClauses) {
		return true
	}
	if multipart := parsed.SingleQuery.MultiPartQuery; multipart != nil {
		for _, part := range multipart.Parts {
			if part != nil && has(part.ReadingClauses) {
				return true
			}
		}
		return multipart.SinglePartQuery != nil && has(multipart.SinglePartQuery.ReadingClauses)
	}
	return false
}

// queryHasOpenTraversal inspects relationship ranges omitted by the semantic walker.
func queryHasOpenTraversal(query *cypher.RegularQuery) bool {
	open := false
	_ = walk.Cypher(query, walk.NewSimpleVisitor(func(node cypher.SyntaxNode, handler walk.VisitorHandler) {
		if pattern, ok := node.(*cypher.RelationshipPattern); ok && pattern.Range != nil && pattern.Range.EndIndex == nil {
			open = true
			handler.SetDone()
		}
	}))
	return open
}

// beginTraversalBudgetForQuery also resets counters for finite compact searches.
func (s *transaction) beginTraversalBudgetForQuery(syntax *cypher.RegularQuery, budgetedCompact bool) error {
	return prepareTraversalBudget(s.ctx, s.driver().Exec, syntax, budgetedCompact)
}
