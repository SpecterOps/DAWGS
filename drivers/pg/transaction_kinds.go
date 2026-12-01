package pg

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/specterops/dawgs/cypher/models/pgsql"
	"github.com/specterops/dawgs/drivers/pg/query"
	"github.com/specterops/dawgs/graph"
)

// emptyKindSnapshot supplies an immutable base for isolated in-memory views.
var emptyKindSnapshot = &kindSnapshot{}

// transactionKindMapper retains a shared immutable snapshot and allocates small
// private overlays only when it learns metadata. Registrations remain private
// until the actual owning transaction commits.
type transactionKindMapper struct {
	// source supplies metadata SQL, shared state and transaction facts independently of graph dispatch.
	source kindMetadataSource

	// snapshot retains the committed base or a private authoritative catalog.
	snapshot *kindSnapshot

	// kinds contains only mappings learned through this SQL unit.
	kinds map[graph.Kind]int16

	// ids is the inverse private lookup delta used by memory-only decoding.
	ids map[int16]graph.Kind

	// registeredKinds retains registrations until their actual SQL unit succeeds.
	registeredKinds map[graph.Kind]int16

	// registeredIDs is the inverse private registration delta.
	registeredIDs map[int16]graph.Kind

	// registeredEpoch prevents old registrations from crossing a publication fence.
	registeredEpoch uint64

	// hasUncommittedKinds excludes private registrations from compilation retention.
	hasUncommittedKinds bool

	// privateCatalog is an authoritative view used by schema assertion or an unverifiable SQL snapshot.
	privateCatalog bool
}

// metadataTransaction bypasses automatic refresh and topology invalidation.
type metadataTransaction struct {
	// transaction provides the delegated transaction operations.
	*transaction
}

// Raw executes trusted SQL without refreshing metadata or changing graph routing.
func (s metadataTransaction) Raw(statement string, parameters map[string]any) graph.Result {
	return s.transaction.raw(statement, parameters)
}

// metadataCache borrows the owning manager's committed metadata when available.
func (s metadataTransaction) metadataCache() *kindCache {
	if s.schemaManager == nil {
		return nil
	}

	return s.schemaManager.kindCache
}

// metadataSQLState preserves ordinary PostgreSQL's idle-autocommit refresh gate.
func (s metadataTransaction) metadataSQLState() kindMetadataSQLState {
	return kindMetadataSQLState{
		inTransaction: s.tx != nil,
		isolation:     s.isolation,
		canRefresh:    s.tx == nil && s.conn != nil && !s.conn.Conn().PgConn().IsBusy() && s.conn.Conn().PgConn().TxStatus() == 'I',
	}
}

// invalidateKindTranslations retires both compilation layers owned by the manager.
func (s metadataTransaction) invalidateKindTranslations() {
	s.schemaManager.invalidateKindTranslations()
}

// base pins the first committed snapshot without copying its maps.
func (s *transactionKindMapper) base() *kindSnapshot {
	if s.snapshot == nil {
		s.snapshot = emptyKindSnapshot
		if cache := s.cache(); cache != nil {
			s.snapshot = cache.current.Load()
		}
	}
	return s.snapshot
}

// latest permits compatible shared fallback while fencing stable snapshots across epochs.
func (s *transactionKindMapper) latest() *kindSnapshot {
	base := s.base()
	if s.privateCatalog {
		return base
	}
	if cache := s.cache(); cache != nil {
		latest := cache.current.Load()
		if latest.epoch != base.epoch && s.sqlState().inTransaction && stableSnapshotIsolation(s.sqlState().isolation) {
			return base
		}
		return latest
	}
	return base
}

// adopt is called only at a query boundary. Stable transactions reconcile a
// changed epoch against their own database snapshot; READ COMMITTED transactions
// discard incompatible lookups while revalidating their own registrations.
func (s *transactionKindMapper) adopt() error {
	if s.cache() == nil || s.privateCatalog {
		return nil
	}
	latest := s.cache().current.Load()
	if latest.epoch != s.base().epoch && s.sqlState().inTransaction && stableSnapshotIsolation(s.sqlState().isolation) {
		// BEGIN does not establish PostgreSQL's snapshot. Read the catalog
		// through this transaction to match whichever snapshot its first data
		// statement acquired, including when this read is that first statement.
		kinds, err := s.readCatalog()
		if err != nil {
			return err
		}
		// Keep the original publication fence: this private view must never
		// resurrect mappings removed from shared metadata by the refresh.
		s.snapshot = kindSnapshotFromCatalog(kinds, s.base().epoch)
		s.kinds, s.ids = nil, nil
		s.privateCatalog = true
		return nil
	}
	if latest.epoch != s.base().epoch {
		if len(s.registeredKinds) > 0 {
			// InsertOrGetKind can return an already committed mapping. Check
			// which registrations are still visible rather than assuming they
			// are all protected by this transaction's uncommitted insertions.
			names := make([]string, 0, len(s.registeredKinds))
			for kind := range s.registeredKinds {
				names = append(names, kind.String())
			}
			started := time.Now()
			kinds, err := query.OnExecutor(s.source).SelectKindsByNames(names)
			s.source.recordKindWork("kind_lookup", started)
			if err != nil {
				return err
			}
			s.registeredKinds, s.registeredIDs = nil, nil
			if len(kinds) > 0 {
				s.registeredKinds = kinds
				s.registeredIDs = make(map[int16]graph.Kind, len(kinds))
				for kind, id := range kinds {
					s.registeredIDs[id] = kind
				}
			} else {
				s.hasUncommittedKinds = false
			}
		}
		s.kinds, s.ids = nil, nil
	}
	s.snapshot = latest
	return nil
}

// kindID resolves private registrations, private lookups and compatible shared snapshots in order.
func (s *transactionKindMapper) kindID(kind graph.Kind) (int16, bool) {
	if id, ok := s.registeredKinds[kind]; ok {
		return id, true
	}
	if id, ok := s.kinds[kind]; ok {
		return id, true
	}
	if id, ok := s.base().kinds[kind]; ok {
		return id, true
	}
	id, ok := s.latest().kinds[kind]
	return id, ok
}

// learn retains a SQL-visible mapping in the owning operation's small private delta.
func (s *transactionKindMapper) learn(kind graph.Kind, id int16) {
	s.base()
	if s.kinds == nil {
		s.kinds = make(map[graph.Kind]int16)
		s.ids = make(map[int16]graph.Kind)
	}
	s.kinds[kind], s.ids[id] = id, kind
}

// register retains a registration with its original publication fence.
func (s *transactionKindMapper) register(kind graph.Kind, id int16) {
	s.base()
	if s.registeredKinds == nil {
		s.registeredKinds = make(map[graph.Kind]int16)
		s.registeredIDs = make(map[int16]graph.Kind)
		s.registeredEpoch = s.base().epoch
	}
	s.registeredKinds[kind], s.registeredIDs[id] = id, kind
}

// MapKinds resolves names with targeted SQL misses, without registering or caching negative answers.
func (s *transactionKindMapper) MapKinds(ctx context.Context, kinds graph.Kinds) ([]int16, error) {
	if len(kinds) == 0 {
		return []int16{}, nil
	}
	ids, missing := s.mapKinds(kinds)
	if len(missing) == 0 {
		return ids, nil
	}
	names := make([]string, 0, len(missing))
	seen := make(map[graph.Kind]struct{}, len(missing))
	for _, kind := range missing {
		if _, ok := seen[kind]; !ok {
			names = append(names, kind.String())
			seen[kind] = struct{}{}
		}
	}
	started := time.Now()
	found, err := query.OnExecutor(s.source).SelectKindsByNames(names)
	s.source.recordKindWork("kind_lookup", started)
	if err != nil {
		return nil, err
	}
	for kind, id := range found {
		s.learn(kind, id)
	}
	if !s.sqlState().inTransaction {
		s.publish()
	}
	ids, missing = s.mapKinds(kinds)
	if len(missing) > 0 {
		return nil, &pgsql.MissingKindsError{Kinds: missing, KindIDs: ids}
	}
	return ids, nil
}

// mapKinds partitions known identifiers and missing names without SQL.
func (s *transactionKindMapper) mapKinds(kinds graph.Kinds) ([]int16, graph.Kinds) {
	ids := make([]int16, 0, len(kinds))
	var missing graph.Kinds
	for _, kind := range kinds {
		if id, ok := s.kindID(kind); ok {
			ids = append(ids, id)
		} else {
			missing = append(missing, kind)
		}
	}
	return ids, missing
}

// MapKind resolves one name using the same private/shared lookup rules.
func (s *transactionKindMapper) MapKind(ctx context.Context, kind graph.Kind) (int16, error) {
	ids, err := s.MapKinds(ctx, graph.Kinds{kind})
	if err != nil {
		return 0, err
	}
	return ids[0], nil
}

// AssertKinds registers missing names inside the supplied SQL scope and stages publication.
func (s *transactionKindMapper) AssertKinds(ctx context.Context, kinds graph.Kinds) ([]int16, error) {
	for _, kind := range kinds {
		if _, ok := s.kindID(kind); ok {
			continue
		}
		started := time.Now()
		id, err := query.OnExecutor(s.source).InsertOrGetKind(kind)
		// A concurrent insertion may commit after this statement's snapshot.
		if errors.Is(err, pgx.ErrNoRows) {
			id, err = query.OnExecutor(s.source).InsertOrGetKind(kind)
		}
		s.source.recordKindWork("kind_register", started)
		if err != nil {
			return nil, err
		}
		s.register(kind, id)
		if s.sqlState().inTransaction {
			s.hasUncommittedKinds = true
		} else {
			s.publish()
		}
	}
	ids, _ := s.mapKinds(kinds)
	return ids, nil
}

// MapKindIDs is memory-only, even for an empty cache or active row stream. A
// miss keeps the existing mapping failure and requests work at a later boundary.
func (s *transactionKindMapper) MapKindIDs(ctx context.Context, ids []int16) (graph.Kinds, error) {
	kinds := make(graph.Kinds, len(ids))
	for i, id := range ids {
		kind, ok := s.registeredIDs[id]
		if !ok {
			kind, ok = s.ids[id]
		}
		if !ok {
			kind, ok = s.base().ids[id]
		}
		if !ok {
			kind, ok = s.latest().ids[id]
		}
		if !ok {
			if cache := s.cache(); cache != nil {
				cache.invalidate()
			}
			return nil, fmt.Errorf("unable to map kind id: %d", id)
		}
		kinds[i] = kind
	}
	return kinds, nil
}

// MapKindID decodes one identifier without issuing nested SQL.
func (s *transactionKindMapper) MapKindID(ctx context.Context, id int16) (graph.Kind, error) {
	kinds, err := s.MapKindIDs(ctx, []int16{id})
	if err != nil {
		return nil, err
	}
	return kinds[0], nil
}

// bypassTranslations prevents private or invalidated catalog views from entering
// either compiler cache after a destructive reload.
func (s *transactionKindMapper) bypassTranslations() bool {
	// A private lookup may see an opaque raw catalog write in this transaction.
	// Its ID is no more suitable for translation retention than a registration.
	return s.privateCatalog || s.hasUncommittedKinds || (len(s.registeredKinds) > 0 && s.registeredEpoch != s.base().epoch) ||
		(len(s.kinds) > 0 && s.sqlState().inTransaction) ||
		(s.cache() != nil && s.base().epoch != s.cache().current.Load().epoch)
}

// publish merges only private deltas after known SQL success.
func (s *transactionKindMapper) publish() {
	cache := s.cache()
	if cache == nil {
		return
	}
	if len(s.kinds)+len(s.registeredKinds) == 0 {
		return
	}
	changes := s.kinds
	if len(changes) == 0 {
		changes = s.registeredKinds
	} else if len(s.registeredKinds) > 0 {
		// Combine only the small private deltas, never an old shared snapshot.
		changes = maps.Clone(changes)
		maps.Copy(changes, s.registeredKinds)
	}
	epoch := s.base().epoch
	if len(s.registeredKinds) > 0 {
		// Registrations retained across an epoch change are still usable by
		// their owner, but cannot republish a catalog view from that epoch.
		epoch = s.registeredEpoch
	}
	if cache.merge(changes, epoch) {
		s.snapshot = cache.current.Load()
		s.kinds, s.ids = nil, nil
		s.registeredKinds, s.registeredIDs = nil, nil
	}
	s.hasUncommittedKinds = false
}

// serviceKinds reloads shared metadata only with an idle autocommit connection.
// Cold callers wait for initialization; warm callers keep their cached view
// during a reload. Stable transactions reconcile only their private catalog.
func (s *transaction) serviceKinds() error {
	if s.schemaManager == nil {
		return nil
	}

	return s.kindMapper.service(s.ctx)
}

// reloadKinds reloads through the same supplied-executor service used by independent sessions.
func (s *transaction) reloadKinds(force bool) (bool, error) {
	return s.kindMapper.reload(force)
}

// recordKindWork sends existing collectors one sample per actual metadata operation. Warm
// bookkeeping does not read a clock or emit samples.
func (s *transaction) recordKindWork(class string, started time.Time) {
	if s.schemaManager != nil {
		s.recordSQLGenerationProfile(SQLGenerationProfile{QueryClass: class, Dispatch: time.Since(started)})
	}
}
