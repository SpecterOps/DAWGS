package pg

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/specterops/dawgs/drivers/pg/query"
	"github.com/specterops/dawgs/graph"
)

// kindMetadataSQLState describes only the SQL facts needed by shared metadata.
type kindMetadataSQLState struct {
	// inTransaction keeps learned and registered mappings private until SQL completion.
	inTransaction bool

	// isolation determines whether a changed epoch needs snapshot-local reconciliation.
	isolation pgx.TxIsoLevel

	// canRefresh permits full shared reloads only on an idle autocommit connection.
	canRefresh bool
}

// kindMetadataSource supplies trusted metadata SQL and its owning SQL state.
// Implementations do not create another graph transaction or own completion.
type kindMetadataSource interface {
	// Executor executes internal metadata SQL without recursive refresh or graph routing.
	query.Executor

	// metadataCache supplies committed snapshots and publication fences, or nil for isolated tests.
	metadataCache() *kindCache

	// metadataSQLState reports current SQL ownership and safe refresh availability.
	metadataSQLState() kindMetadataSQLState

	// invalidateKindTranslations retires compiled SQL after a destructive catalog reload.
	invalidateKindTranslations()

	// recordKindWork reports one sample per actual metadata SQL operation.
	recordKindWork(string, time.Time)
}

// completeSQL applies an owner's actual SQL receipt to private metadata exactly
// where that owner finishes its unit. Owners retain single-use completion state;
// the mapper remains reusable across ordinary batch units.
func (s *transactionKindMapper) completeSQL(outcome CommitOutcome) {
	if s == nil {
		return
	}

	switch outcome {
	case CommitSucceeded:
		s.publish()

	case CommitRejected:
		// Rollback discards learned and registered deltas without touching committed state.

	default:
		if cache := s.cache(); cache != nil {
			cache.fence()
			s.source.invalidateKindTranslations()
		}
	}

	s.kinds, s.ids = nil, nil
	s.registeredKinds, s.registeredIDs = nil, nil
	s.hasUncommittedKinds = false
}

// compilationKindMapper exposes shared cache policy without replacing the guarded public mapper.
func compilationKindMapper(mapper KindMapper) *transactionKindMapper {
	switch typed := mapper.(type) {
	case *transactionKindMapper:
		return typed

	case *SessionMetadata:
		return typed.mapper

	default:
		return nil
	}
}

// ownsKindMapper permits retention only for metadata validated by this manager's cache.
func (s *SchemaManager) ownsKindMapper(mapper KindMapper) bool {
	if mapper == s {
		return true
	}

	local := compilationKindMapper(mapper)
	return local != nil && local.cache() == s.kindCache
}

// kindSnapshotFromCatalog builds a complete immutable view from an owned catalog read.
func kindSnapshotFromCatalog(kinds map[graph.Kind]int16, epoch uint64) *kindSnapshot {
	ids := make(map[int16]graph.Kind, len(kinds))
	for kind, id := range kinds {
		ids[id] = kind
	}

	return &kindSnapshot{
		kinds:  kinds,
		ids:    ids,
		epoch:  epoch,
		loaded: true,
	}
}

// cache returns the source's shared metadata without requiring a graph transaction.
func (s *transactionKindMapper) cache() *kindCache {
	if s == nil || s.source == nil {
		return nil
	}

	return s.source.metadataCache()
}

// sqlState obtains current transaction facts only when metadata policy needs them.
func (s *transactionKindMapper) sqlState() kindMetadataSQLState {
	if s.source == nil {
		return kindMetadataSQLState{}
	}

	return s.source.metadataSQLState()
}

// readCatalog reads through the supplied SQL scope outside publication locks.
func (s *transactionKindMapper) readCatalog() (map[graph.Kind]int16, error) {
	var (
		started    = time.Now()
		kinds, err = query.OnExecutor(s.source).SelectKinds()
	)
	s.source.recordKindWork(sqlGenerationKindRefreshClass, started)

	if err != nil {
		return nil, err
	}

	return kinds, nil
}

// initializeCatalog initializes a verified session before its first transactional
// SQL statement, so the read contains no catalog writes from this unit. Like an
// ordinary autocommit bootstrap, it can publish those committed mappings at once.
// A raced read stays private and uncached rather than replacing newer metadata.
func (s *transactionKindMapper) initializeCatalog(ctx context.Context) error {
	cache := s.cache()
	if err := cache.lockRefresh(ctx); err != nil {
		return err
	}
	defer cache.unlockRefresh()

	if initialized := cache.current.Load(); initialized.loaded {
		// No transactional statement has run, so waiting did not establish an older SQL snapshot.
		s.snapshot = initialized
		return nil
	}

	var (
		base       = cache.current.Load()
		generation = cache.requested.Load()
	)
	if kinds, err := s.readCatalog(); err != nil {
		return err
	} else {
		if installed := cache.replaceSnapshot(base, generation, kinds, false, s.source.invalidateKindTranslations); installed != nil {
			s.snapshot = installed
		} else {
			cache.invalidate()
			s.snapshot = kindSnapshotFromCatalog(kinds, base.epoch)
			s.privateCatalog = true
		}

		return nil
	}
}

// service reloads only at safe autocommit boundaries, then adopts committed metadata.
// Cold callers wait for initialization; warm callers need not wait for a reload.
func (s *transactionKindMapper) service(ctx context.Context) error {
	cache := s.cache()
	if cache == nil || s.privateCatalog {
		return nil
	}
	if cache.pending() && s.sqlState().canRefresh {
		cold := !cache.current.Load().loaded
		if cold {
			if err := cache.lockRefresh(ctx); err != nil {
				return err
			}
		} else if !cache.tryLockRefresh() {
			return s.adopt()
		}
		defer cache.unlockRefresh()

		for cache.pending() {
			if _, err := s.reload(false); err != nil {
				return err
			}
			if !cold || cache.current.Load().loaded {
				break
			}
		}
	}

	return s.adopt()
}

// reload installs a full catalog only if publication and invalidation have not raced it.
func (s *transactionKindMapper) reload(force bool) (bool, error) {
	var (
		cache      = s.cache()
		base       = cache.current.Load()
		generation = cache.requested.Load()
	)
	if kinds, err := s.readCatalog(); err != nil {
		return false, err
	} else {
		installed := cache.replace(base, generation, kinds, force, s.source.invalidateKindTranslations)
		if !installed {
			cache.invalidate()
		}

		return installed, nil
	}
}
