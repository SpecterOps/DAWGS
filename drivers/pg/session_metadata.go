package pg

import (
	"context"
	"errors"
	"maps"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/specterops/dawgs/drivers/pg/model"
	"github.com/specterops/dawgs/drivers/pg/query"
	"github.com/specterops/dawgs/graph"
)

var (
	// ErrMetadataSessionRequired rejects metadata binding without an explicit SQL session.
	ErrMetadataSessionRequired = errors.New("metadata binding requires a SQL session and schema manager")

	// ErrMetadataLifecycleRequired prevents bindings whose SQL receipt cannot be observed automatically.
	ErrMetadataLifecycleRequired = errors.New("metadata binding requires a community-owned SQL session lifecycle")

	// ErrMetadataFinished prevents metadata access after its SQL unit completes.
	ErrMetadataFinished = errors.New("metadata SQL unit has finished")

	// ErrMetadataReadOnly rejects registrations without an injected mutation boundary.
	ErrMetadataReadOnly = errors.New("metadata kind registration requires mutation execution")
)

// MutationExecutor checks the caller's write boundary before metadata registration.
// Implementations retain admission and write tracking and invoke work at most once.
// The executor must not begin or commit an independent SQL unit.
type MutationExecutor interface {
	// Mutate checks the owning mutation boundary before invoking work.
	Mutate(work func() error) error
}

// SessionMetadata owns a catalog view read through a supplied community SQL session.
// It starts no transaction and owns no connection, admission, guards, or commit.
// Bind only after the caller establishes its SQL scope. Use on the session's
// execution goroutine. The SQL session completes metadata automatically from its
// actual SQL receipt, including success before a later publication failure.
// A nil mutation executor permits catalog reads and compilation but rejects
// every kind assertion. Registration requires an active SQL transaction.
// Validated sessions share ordinary pg snapshots and small private deltas;
// unverified owned scopes retain a private authoritative catalog.
type SessionMetadata struct {
	// ctx retains the operation lifetime established before metadata binding.
	ctx context.Context

	// session executes metadata SQL through the caller's existing SQL snapshot.
	session SQLSession

	// manager shares compilation and committed kind publication with ordinary pg.
	manager *SchemaManager

	// mutation checks the caller's write boundary before any registration.
	mutation MutationExecutor

	// mapper is the same snapshot/delta/adoption implementation used by ordinary pg.
	mapper *transactionKindMapper

	// leased provides verified SQL lifecycle facts when the session is community-owned.
	leased *pooledSQLSession

	// shared permits committed-cache adoption only for a matching pool and an unstarted SQL snapshot.
	shared bool

	// finished makes completion single-use and prevents late builder metadata work.
	finished bool

	// schema stages supplied-session schema/default publication until actual SQL completion.
	schema *schemaCompletion
}

// sessionMetadataQuery adapts trusted metadata SQL without creating a graph transaction.
type sessionMetadataQuery struct {
	// metadata supplies the same operation context, SQL session, and decoder view.
	metadata *SessionMetadata
}

// Raw uses the supplied SQL session directly, preserving protocol and result formats.
func (s sessionMetadataQuery) Raw(statement string, parameters map[string]any) graph.Result {
	metadata := s.metadata
	if err := metadata.active(metadata.ctx); err != nil {
		return graph.NewErrorResult(err)
	} else if rows, err := metadata.session.QuerySQL(metadata.ctx, statement, pgx.NamedArgs(parameters)); err != nil {
		return graph.NewErrorResult(err)
	} else {
		return NewResult(metadata.ctx, rows, metadata)
	}
}

// metadataCache supplies the same committed snapshots as ordinary transactions.
func (s sessionMetadataQuery) metadataCache() *kindCache {
	return s.metadata.manager.kindCache
}

// metadataSQLState trusts only community-owned, validated session state.
func (s sessionMetadataQuery) metadataSQLState() kindMetadataSQLState {
	if !s.metadata.shared {
		// An unverifiable supplied scope must never publish registrations as autocommit.
		return kindMetadataSQLState{
			inTransaction: true,
		}
	}

	return s.metadata.leased.metadataSQLState()
}

// invalidateKindTranslations retires SQL retained by this metadata manager.
func (s sessionMetadataQuery) invalidateKindTranslations() {
	s.metadata.manager.invalidateKindTranslations()
}

// recordKindWork preserves one profile sample for each actual metadata operation.
func (s sessionMetadataQuery) recordKindWork(class string, started time.Time) {
	if collector, ok := s.metadata.manager.translationCacheProvider.(SQLGenerationProfileCollector); ok {
		collector.RecordSQLGenerationProfile(SQLGenerationProfile{
			QueryClass: class,
			Dispatch:   time.Since(started),
		})
	}
}

// metadataSQLState reports idle autocommit availability without performing SQL.
func (s *pooledSQLSession) metadataSQLState() kindMetadataSQLState {
	s.rowsLock.Lock()
	hasRows := len(s.rows) > 0
	s.rowsLock.Unlock()

	state := kindMetadataSQLState{
		inTransaction: s.tx != nil,
		isolation:     s.config.Options.IsoLevel,
		canRefresh:    s.tx == nil && !hasRows && !s.finished && !s.committed && !s.released && !s.discardConnection,
	}
	if connection, ok := s.connection.(pooledSQLConnection); ok && state.canRefresh {
		state.canRefresh = !connection.Conn.Conn().PgConn().IsBusy() && connection.Conn.Conn().PgConn().TxStatus() == 'I'
	}

	return state
}

// BindMetadata borrows the shared metadata algorithm without beginning or owning SQL.
// A community SQL session from this manager's pool can reuse committed snapshots
// when bound before its first transactional SQL statement. Other owned scopes read
// a private catalog and bypass compilation retention. A verified cold bootstrap
// contains only committed mappings because no transactional SQL preceded it.
// Registrations and later learned deltas remain private until SQL succeeds.
// The session owns completion of every binding, including setup failure. Unknown
// lifecycle implementations are rejected rather than requiring manual receipts.
func (s *SchemaManager) BindMetadata(ctx context.Context, session SQLSession, mutation MutationExecutor) (*SessionMetadata, error) {
	return s.bindMetadata(ctx, session, mutation, true)
}

// bindMetadata services ordinary query boundaries and defers explicit maintenance
// catalog reads until their owning service has established storage.
func (s *SchemaManager) bindMetadata(ctx context.Context, session SQLSession, mutation MutationExecutor, queryBoundary bool) (_ *SessionMetadata, bindErr error) {
	leased, owned := session.(*pooledSQLSession)
	if owned && leased != nil {
		defer func() {
			if bindErr != nil && !leased.committed && !leased.finished && !leased.released {
				leased.rowErr = errors.Join(leased.rowErr, bindErr)
			}
		}()
	}
	if s == nil || session == nil {
		return nil, ErrMetadataSessionRequired
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	if !owned {
		return nil, ErrMetadataLifecycleRequired
	}
	if leased == nil {
		return nil, ErrMetadataSessionRequired
	}

	metadata := &SessionMetadata{
		ctx:      ctx,
		session:  session,
		manager:  s,
		mutation: mutation,
		leased:   leased,
	}
	metadata.shared = s.pool != nil && s.pool == leased.pool && !leased.transactionSQLIssued && leased.config.Options.BeginQuery == ""
	if leased.tx == nil && !leased.metadataSQLState().canRefresh {
		metadata.shared = false
	}
	if err := metadata.active(ctx); err != nil {
		return nil, err
	}

	mapper := &transactionKindMapper{
		source: sessionMetadataQuery{
			metadata: metadata,
		},
		snapshot: s.kindCache.current.Load(),
	}
	metadata.mapper = mapper
	leased.metadata = append(leased.metadata, metadata)
	if metadata.shared {
		if queryBoundary && !mapper.snapshot.loaded && mapper.sqlState().inTransaction {
			if err := mapper.initializeCatalog(ctx); err != nil {
				return nil, err
			}
		}
		if queryBoundary {
			if err := metadata.BeforeQuery(); err != nil {
				return nil, err
			}
		}
	} else if queryBoundary {
		if kinds, err := mapper.readCatalog(); err != nil {
			return nil, err
		} else {
			mapper.snapshot = kindSnapshotFromCatalog(kinds, mapper.base().epoch)
			mapper.privateCatalog = true
		}
	}

	return metadata, nil
}

// active prevents metadata and compilation work after completion or cancellation.
func (s *SessionMetadata) active(ctx context.Context) error {
	if s.finished || s.leased != nil && (s.leased.finished || s.leased.committed || s.leased.released) {
		return ErrMetadataFinished
	}
	if s.leased != nil && s.leased.discardConnection {
		return ErrSQLSessionUncertain
	}
	if err := s.ctx.Err(); err != nil {
		return err
	}

	return ctx.Err()
}

// SelectGraph looks up existing graph and partition metadata without reconciling schema.
// It performs SQL immediately and never changes the caller's graph target.
func (s *SessionMetadata) SelectGraph(schema graph.Graph) (model.Graph, error) {
	if err := s.active(s.ctx); err != nil {
		return model.Graph{}, err
	}

	return query.OnExecutor(sessionMetadataQuery{
		metadata: s,
	}).SelectGraphByName(schema.Name)
}

// BeforeQuery services metadata only at an idle query boundary, then adopts
// compatible committed state. Call before graph SQL or direct typed operations,
// never during row decoding. CompileText and CompileAST call it automatically.
// An unverified SQL scope retains its private catalog and conservative cache bypass.
func (s *SessionMetadata) BeforeQuery() error {
	if err := s.active(s.ctx); err != nil {
		return err
	}

	return s.mapper.service(s.ctx)
}

// MapKinds resolves shared/private mappings and targeted SQL misses without registration.
func (s *SessionMetadata) MapKinds(ctx context.Context, kinds graph.Kinds) ([]int16, error) {
	if err := s.active(ctx); err != nil {
		return nil, err
	}

	return s.mapper.MapKinds(ctx, kinds)
}

// MapKind resolves one kind using the transaction-local catalog.
func (s *SessionMetadata) MapKind(ctx context.Context, kind graph.Kind) (int16, error) {
	if ids, err := s.MapKinds(ctx, graph.Kinds{kind}); err != nil {
		return 0, err
	} else {
		return ids[0], nil
	}
}

// MapKindIDs decodes kinds without SQL, including while the session has active rows.
func (s *SessionMetadata) MapKindIDs(ctx context.Context, ids []int16) (graph.Kinds, error) {
	if err := s.active(ctx); err != nil {
		return nil, err
	}

	return s.mapper.MapKindIDs(ctx, ids)
}

// MapKindID decodes one identifier from the unit's private catalog.
func (s *SessionMetadata) MapKindID(ctx context.Context, id int16) (graph.Kind, error) {
	if kinds, err := s.MapKindIDs(ctx, []int16{id}); err != nil {
		return nil, err
	} else {
		return kinds[0], nil
	}
}

// AssertKinds registers missing kinds through the injected mutation boundary.
// Registrations remain private until the owning SQL session confirms commit.
func (s *SessionMetadata) AssertKinds(ctx context.Context, kinds graph.Kinds) ([]int16, error) {
	if err := s.active(ctx); err != nil {
		return nil, err
	}
	if s.mutation == nil {
		return nil, ErrMetadataReadOnly
	}

	var ids []int16
	if err := s.mutation.Mutate(func() error {
		if err := s.active(ctx); err != nil {
			return err
		} else if s.leased.tx == nil {
			return ErrSQLTransactionRequired
		} else if registered, err := s.mapper.AssertKinds(ctx, kinds); err != nil {
			return err
		} else {
			ids = registered
			return nil
		}
	}); err != nil {
		return nil, err
	}

	return ids, nil
}

// CompileText compiles Cypher with this unit's catalog and owned parameter keys.
func (s *SessionMetadata) CompileText(source string, parameters map[string]any, graphID int32) (CompiledQuery, error) {
	if err := s.BeforeQuery(); err != nil {
		return CompiledQuery{}, err
	}

	return s.manager.CompileTextQuery(s.ctx, source, maps.Clone(parameters), graphID, s)
}

// CompileAST preserves typed syntax and request-local bindings during compilation.
func (s *SessionMetadata) CompileAST(prepared PreparedQuery, graphID int32) (CompiledQuery, error) {
	if err := s.BeforeQuery(); err != nil {
		return CompiledQuery{}, err
	}

	return s.manager.CompilePreparedQuery(s.ctx, prepared, graphID, s)
}

// invalidateKindMetadata fences private catalog publication and invalidates retained SQL.
// Call after schema/catalog changes or uncertain SQL completion; ordinary pg
// refreshes committed metadata at its next safe boundary. Stable and unverified
// views retain their own SQL catalog; verified READ COMMITTED views adopt safely.
func (s *SchemaManager) invalidateKindMetadata() {
	s.kindCache.fence()
	s.invalidateKindTranslations()
}

// completeSQL receives only the owning session's SQL receipt, independently of
// policy errors. It publishes, discards or invalidates metadata once, with no
// application-supplied outcome and no SQL or callback replay.
func (s *SessionMetadata) completeSQL(outcome CommitOutcome) {
	if s.finished {
		return
	}
	s.finished = true

	s.completeSchema(outcome)
	s.mapper.completeSQL(outcome)
}
