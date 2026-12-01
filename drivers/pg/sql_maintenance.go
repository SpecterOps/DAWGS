package pg

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/specterops/dawgs/drivers/pg/model"
	"github.com/specterops/dawgs/drivers/pg/query"
	"github.com/specterops/dawgs/graph"
)

// ErrSQLPoolMaintenanceSession rejects maintenance outside its own inspected SQL unit.
var ErrSQLPoolMaintenanceSession = errors.New("SQL pool maintenance requires its own simple-protocol session in the requested SQL state")

// schemaCompletion stages authoritative metadata until its SQL owner's actual receipt.
type schemaCompletion struct {
	// base identifies the shared catalog observed before transactional schema work.
	base *kindSnapshot

	// request prevents a racing invalidation from being acknowledged by an older catalog.
	request uint64

	// kinds contains the full transaction-local catalog after schema reconciliation.
	kinds map[graph.Kind]int16

	// graphs contains only definitions reconciled within this SQL unit.
	graphs map[string]model.Graph

	// defaultGraph stages the first-success default without changing it before commit.
	defaultGraph *model.Graph

	// resetConnections retires physical state only after successful SQL completion.
	resetConnections bool
}

// maintenanceSession validates concrete lease identity and transaction state without acquiring SQL resources.
func (s *SQLPool) maintenanceSession(ctx context.Context, session SQLSession, transactional bool) (*pooledSQLSession, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	} else if err := sqlPoolAccessError(s.runtime, s); err != nil {
		return nil, err
	} else if leased, ok := session.(*pooledSQLSession); !ok || leased == nil || leased.pool != s.pool {
		return nil, ErrSQLPoolMaintenanceSession
	} else if leased.finished || leased.committed || leased.released || leased.discardConnection ||
		leased.config.Options.BeginQuery != "" || leased.config.QueryExecMode != pgx.QueryExecModeSimpleProtocol || (leased.tx != nil) != transactional {
		return nil, ErrSQLPoolMaintenanceSession
	} else if err := leased.closeRows(ctx); err != nil {
		return nil, err
	} else if !transactional && !leased.metadataSQLState().canRefresh {
		return nil, ErrSQLPoolMaintenanceSession
	} else {
		return leased, nil
	}
}

// assertSchemaStorage shares native base DDL and private catalog bootstrap with supplied-session maintenance.
func assertSchemaStorage(source kindMetadataSource, mapper *transactionKindMapper, ctx context.Context, schema graph.Schema) error {
	if err := query.OnExecutor(source).CreateSchema(); err != nil {
		return err
	}

	var (
		started    = time.Now()
		kinds, err = query.OnExecutor(source).SelectKinds()
	)
	source.recordKindWork(sqlGenerationKindRefreshClass, started)
	if err != nil {
		return err
	}

	mapper.snapshot = kindSnapshotFromCatalog(kinds, source.metadataCache().current.Load().epoch)
	mapper.privateCatalog = true

	for _, definition := range schema.Graphs {
		required := append(append(graph.Kinds{}, definition.Nodes...), definition.Edges...)

		if _, err := mapper.AssertKinds(ctx, required); err != nil {
			return err
		}
	}

	return nil
}

// reconcileGraph uses the same metadata SQL for native and supplied-session graph assertion.
func reconcileGraph(executor query.Executor, schema graph.Graph) (model.Graph, error) {
	operations := query.OnExecutor(executor)

	if definition, err := operations.SelectGraphByName(schema.Name); err != nil {
		if !errors.Is(err, pgx.ErrNoRows) {
			return model.Graph{}, err
		}

		return operations.CreateGraph(schema)
	} else {
		return operations.AssertGraph(schema, definition)
	}
}

// AssertSchema reconciles base storage and every declared graph on the supplied
// active transaction. The caller serializes catalog changes. No lease, BEGIN or
// COMMIT is created here. Metadata publication and physical reset follow only the
// owning SQL session's actual completion; rollback discards every staged definition.
func (s *SQLPool) AssertSchema(ctx context.Context, session SQLSession, schema graph.Schema) (schemaErr error) {
	if _, err := s.maintenanceSession(ctx, session, true); err != nil {
		return err
	} else if metadata, err := s.manager.bindMetadata(ctx, session, nil, false); err != nil {
		return err
	} else {
		defer func() {
			if schemaErr != nil {
				metadata.leased.rowErr = errors.Join(metadata.leased.rowErr, schemaErr)
			}
		}()

		completion := &schemaCompletion{
			base:             s.manager.kindCache.current.Load(),
			request:          s.manager.kindCache.requested.Load(),
			graphs:           map[string]model.Graph{},
			resetConnections: true,
		}

		if err := assertSchemaStorage(sessionMetadataQuery{
			metadata: metadata,
		}, metadata.mapper, ctx, schema); err != nil {
			return err
		}

		for _, definition := range schema.Graphs {
			if definition.Name == schema.DefaultGraph.Name {
				continue
			}

			if asserted, err := reconcileGraph(sessionMetadataQuery{
				metadata: metadata,
			}, definition); err != nil {
				return err
			} else {
				completion.graphs[definition.Name] = asserted
			}
		}

		if schema.DefaultGraph.Name != "" {
			if asserted, err := reconcileGraph(sessionMetadataQuery{
				metadata: metadata,
			}, schema.DefaultGraph); err != nil {
				return err
			} else {
				completion.graphs[asserted.Name] = asserted
				completion.defaultGraph = &asserted
			}
		}

		if kinds, err := query.OnExecutor(sessionMetadataQuery{
			metadata: metadata,
		}).SelectKinds(); err != nil {
			return err
		} else {
			completion.kinds = kinds
			metadata.schema = completion
			return nil
		}
	}
}

// SetDefaultGraph validates an existing graph on the caller's transaction and
// stages its selection. Only actual SQL success may establish the immutable default.
func (s *SQLPool) SetDefaultGraph(ctx context.Context, session SQLSession, schema graph.Graph) (selectionErr error) {
	if _, err := s.maintenanceSession(ctx, session, true); err != nil {
		return err
	} else if metadata, err := s.manager.bindMetadata(ctx, session, nil, false); err != nil {
		return err
	} else {
		defer func() {
			if selectionErr != nil {
				metadata.leased.rowErr = errors.Join(metadata.leased.rowErr, selectionErr)
			}
		}()

		if definition, err := metadata.SelectGraph(schema); err != nil {
			return err
		} else {
			metadata.schema = &schemaCompletion{
				defaultGraph: &definition,
			}
			return nil
		}
	}
}

// completeSchema publishes staged schema/default state only on the owning session's successful receipt.
func (s *SessionMetadata) completeSchema(outcome CommitOutcome) {
	if s.schema == nil || outcome != CommitSucceeded {
		return
	}

	if s.schema.kinds != nil {
		if !s.manager.kindCache.replace(s.schema.base, s.schema.request, s.schema.kinds, true, s.manager.invalidateKindTranslations) {
			s.manager.invalidateKindMetadata()
		}
	}

	s.manager.lock.Lock()
	for name, definition := range s.schema.graphs {
		s.manager.graphs[name] = definition
	}
	s.manager.lock.Unlock()

	if definition := s.schema.defaultGraph; definition != nil {
		s.manager.setDefaultGraph(*definition, graph.Graph{
			Name: definition.Name,
		})
	}

	if s.schema.resetConnections {
		s.manager.pool.Reset()
	}
}

// optimizationSession adapts the active SQL owner to the native autocommit phase executor.
type optimizationSession struct {
	// session retains the caller's guard and actual physical lease throughout every phase.
	session SQLSession
}

// Exec preserves inspection and simple protocol through the supplied SQL owner.
func (s optimizationSession) Exec(ctx context.Context, statement string, arguments ...any) (pgconn.CommandTag, error) {
	return s.session.ExecSQL(ctx, statement, arguments...)
}

// Query tracks phase enumeration rows through the same SQL owner.
func (s optimizationSession) Query(ctx context.Context, statement string, arguments ...any) (pgx.Rows, error) {
	return s.session.QuerySQL(ctx, statement, arguments...)
}

// OptimizeStorage runs the native VACUUM/concurrent DROP/REINDEX implementation
// on the caller's idle autocommit lease. The caller owns admission and serialization.
func (s *SQLPool) OptimizeStorage(ctx context.Context, session SQLSession) error {
	if _, err := s.maintenanceSession(ctx, session, false); err != nil {
		return err
	}

	return optimizeStorage(ctx, optimizationSession{
		session: session,
	})
}
