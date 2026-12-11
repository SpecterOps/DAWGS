//go:build manual_integration

package pg_test

import (
	"context"
	_ "embed"
	"errors"
	"fmt"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/specterops/dawgs/cypher/frontend"
	"github.com/specterops/dawgs/drivers/pg"
	"github.com/specterops/dawgs/graph"
	"github.com/specterops/dawgs/query"
	"github.com/stretchr/testify/require"
)

const (
	// sqlConsumerGraphName selects only the session-local fixture graph.
	sqlConsumerGraphName = "ep1d_contract"

	// sqlConsumerCacheEntries retains read, mutation and typed collision controls.
	sqlConsumerCacheEntries = 16

	// sqlConsumerPostStateQuery observes exact mutation effects in temporary state.
	sqlConsumerPostStateQuery = "select (properties ->> 'marked')::bigint from pg_temp.node order by id"

	// sqlConsumerCreateQuery registers a kind and inserts through the temporary node sequence.
	sqlConsumerCreateQuery = "CREATE (n:Fresh {marked: $marked}) RETURN id(n)"
)

// sqlConsumerSchema creates no persistent tables, types, functions or graph data.
//
//go:embed testdata/sql_consumer.sql
var sqlConsumerSchema string

// sqlConsumer executes compiled queries through public community primitives.
// It has no pg.Driver, graph.Transaction, graph-storage facade or private mapper.
// The supplied executor owns mutation policy; the SQL session owns completion.
type sqlConsumer struct {
	// ctx carries the caller's admitted operation lifetime.
	ctx context.Context

	// session owns the actual leased SQL unit and tracked rows.
	session pg.SQLSession

	// manager supplies shared compilation and cache policy.
	manager *pg.SchemaManager

	// metadata supplies the shared kind algorithm bound to this SQL unit.
	metadata *pg.SessionMetadata

	// mutation checks the caller's boundary for both SQL writes and registration.
	mutation pg.MutationExecutor

	// graphID is resolved explicitly by the caller before query execution.
	graphID int32
}

// execute checks the supplied mutation boundary before compiling or issuing writes.
func (s sqlConsumer) execute(mutating bool, compile func() (pg.CompiledQuery, error)) ([]int64, error) {
	var values []int64
	work := func() error {
		if err := s.metadata.BeforeQuery(); err != nil {
			return err
		} else if compiled, err := compile(); err != nil {
			return err
		} else if rows, err := s.session.QuerySQL(s.ctx, compiled.Statement, pgx.NamedArgs(compiled.Parameters)); err != nil {
			return err
		} else {
			defer rows.Close()
			for rows.Next() {
				var value int64
				if err := rows.Scan(&value); err != nil {
					return err
				}
				values = append(values, value)
			}
			return rows.Err()
		}
	}
	if mutating {
		if s.mutation == nil {
			return nil, pg.ErrMetadataReadOnly
		}
		err := s.mutation.Mutate(work)
		return values, err
	}

	err := work()
	return values, err
}

// text parses before metadata work and uses the explicit-mapper text compiler.
func (s sqlConsumer) text(source string, parameters map[string]any) ([]int64, error) {
	if syntax, err := frontend.ParseCypher(frontend.NewContext(), source); err != nil {
		return nil, err
	} else if prepared, err := pg.PrepareQueryAST(syntax); err != nil {
		return nil, err
	} else {
		return s.execute(prepared.IsMutation(), func() (pg.CompiledQuery, error) {
			return s.manager.CompileTextQuery(s.ctx, source, parameters, s.graphID, s.metadata)
		})
	}
}

// typed builds and compiles owned syntax without using its diagnostic source as input.
func (s sqlConsumer) typed(criteria ...graph.Criteria) ([]int64, error) {
	builder := query.NewBuilder(nil)
	builder.Apply(criteria...)
	if syntax, err := builder.Build(false); err != nil {
		return nil, err
	} else if prepared, err := pg.PrepareQueryAST(syntax); err != nil {
		return nil, err
	} else {
		return s.execute(prepared.IsMutation(), func() (pg.CompiledQuery, error) {
			return s.manager.CompilePreparedQuery(s.ctx, prepared, s.graphID, s.metadata)
		})
	}
}

// sqlConsumerQueries runs identical assertions through native and independent execution.
type sqlConsumerQueries struct {
	// text executes a scalar-result Cypher query with request-local bindings.
	text func(string, map[string]any) ([]int64, error)

	// typed executes node-builder criteria with their original typed distinctions.
	typed func(...graph.Criteria) ([]int64, error)
}

// collectSQLConsumerGraph closes native graph results and retains terminal errors.
func collectSQLConsumerGraph(result graph.Result) ([]int64, error) {
	defer result.Close()
	var values []int64
	for result.Next() {
		var value int64
		if err := result.Scan(&value); err != nil {
			return nil, err
		}
		values = append(values, value)
	}

	return values, result.Error()
}

// runSQLConsumerUnit preserves each consumer's actual SQL owner and delegate cleanup.
func runSQLConsumerUnit(fixture sqlSessionIntegrationFixture, manager *pg.SchemaManager, supplied bool, mutation pg.MutationExecutor, work func(sqlConsumerQueries) error) error {
	if !supplied {
		return manager.WriteTransaction(fixture.context, func(tx graph.Transaction) error {
			tx.WithGraph(graph.Graph{
				Name: sqlConsumerGraphName,
			})
			return work(sqlConsumerQueries{
				text: func(source string, parameters map[string]any) ([]int64, error) {
					return collectSQLConsumerGraph(tx.Query(source, parameters))
				},
				typed: func(criteria ...graph.Criteria) ([]int64, error) {
					var values []int64
					err := tx.Nodes().Query(func(result graph.Result) error {
						var err error
						values, err = collectSQLConsumerGraph(result)
						return err
					}, criteria...)
					return values, err
				},
			})
		}, pg.OptionSetQueryExecMode(pgx.QueryExecModeExec))
	}

	if session, err := pg.AcquireSQLSession(fixture.context, fixture.pool, pg.Config{
		Options: pgx.TxOptions{
			IsoLevel:   pgx.ReadCommitted,
			AccessMode: pgx.ReadWrite,
		},
		QueryExecMode: pgx.QueryExecModeExec,
	}); err != nil {
		return err
	} else {
		defer session.Release()
		defer session.FinishSQL()
		if err := session.BeginSQL(fixture.context); err != nil {
			return err
		} else if metadata, err := manager.BindMetadata(fixture.context, session, mutation); err != nil {
			return err
		} else if target, err := metadata.SelectGraph(graph.Graph{
			Name: sqlConsumerGraphName,
		}); err != nil {
			return err
		} else {
			consumer := sqlConsumer{
				ctx:      fixture.context,
				session:  session,
				manager:  manager,
				metadata: metadata,
				mutation: mutation,
				graphID:  target.ID,
			}
			if err := work(sqlConsumerQueries{
				text:  consumer.text,
				typed: consumer.typed,
			}); err != nil {
				return err
			}

			_, err := session.CommitSQL(fixture.context)
			return err
		}
	}
}

// newSQLConsumerFixture confines every connection to temporary state, including replacements.
func newSQLConsumerFixture(t *testing.T, trace *metadataIntegrationTrace) sqlSessionIntegrationFixture {
	t.Helper()

	fixture := newSQLSessionIntegrationFixtureWithConfig(t, pg.Config{
		QueryExecMode: pgx.QueryExecModeExec,
	}, trace)
	_, err := fixture.session.ExecSQL(fixture.context, sqlConsumerSchema, pgx.QueryExecModeSimpleProtocol)
	require.NoError(t, err)
	fixture.session.Release()
	return fixture
}

func TestSQLConsumerPostgresMultipartResultCloseAfterCommit(t *testing.T) {
	fixture := newSQLSessionIntegrationFixture(t)
	ctx, session := fixture.context, fixture.session
	_, err := session.ExecSQL(ctx, sqlConsumerSchema, pgx.QueryExecModeSimpleProtocol)
	require.NoError(t, err)

	manager := pg.NewSchemaManager(fixture.pool, 0)
	t.Cleanup(manager.Close)
	require.NoError(t, session.BeginSQL(ctx))
	metadata, err := manager.BindMetadata(ctx, session, nil)
	require.NoError(t, err)
	target, err := metadata.SelectGraph(graph.Graph{Name: sqlConsumerGraphName})
	require.NoError(t, err)
	syntax, err := manager.ParseQuery("CREATE (n {marked: $marked}) WITH n RETURN id(n)")
	require.NoError(t, err)
	require.True(t, pg.QueryNeedsStages(syntax))

	result := pg.ExecuteMultipartQuery(ctx, session, syntax, map[string]any{"marked": int64(77)}, target.ID, metadata, pg.MultipartOptions{})
	require.NoError(t, result.Error())
	require.True(t, result.Next(), "%v", result.Error())

	outcome, err := session.CommitSQL(ctx)
	require.NoError(t, err)
	require.Equal(t, pg.CommitSucceeded, outcome)
	result.Close()
	require.NoError(t, result.Error())
	require.False(t, result.Next())

	session.Release()
	assertSQLConsumerPostState(t, fixture, []int64{0, 0, 77})
}

// assertSQLConsumerPostState verifies exact stored values after the actual unit finishes.
func assertSQLConsumerPostState(t *testing.T, fixture sqlSessionIntegrationFixture, expected []int64) {
	t.Helper()

	rows, err := fixture.pool.Query(fixture.context, sqlConsumerPostStateQuery)
	require.NoError(t, err)
	defer rows.Close()
	var values []int64
	for rows.Next() {
		var value int64
		require.NoError(t, rows.Scan(&value))
		values = append(values, value)
	}
	require.NoError(t, rows.Err())
	require.Equal(t, expected, values)
}

// TestSQLConsumerPostgresTemplates proves read/mutation rebinding through actual SQL in both consumers.
func TestSQLConsumerPostgresTemplates(t *testing.T) {
	for _, optimized := range []bool{false, true} {
		t.Run(fmt.Sprintf("optimized=%t", optimized), func(t *testing.T) {
			previous := pg.SetOptimizedTranslation(optimized)
			t.Cleanup(func() { pg.SetOptimizedTranslation(previous) })
			for _, supplied := range []bool{false, true} {
				t.Run(fmt.Sprintf("supplied=%t", supplied), func(t *testing.T) {
					trace := &metadataIntegrationTrace{}
					fixture := newSQLConsumerFixture(t, trace)
					manager := pg.NewSchemaManagerWithTranslationCache(fixture.pool, 0, sqlConsumerCacheEntries)
					err := runSQLConsumerUnit(fixture, manager, supplied, &metadataExternalMutation{}, func(queries sqlConsumerQueries) error {
						for _, mutating := range []bool{false, true} {
							for _, wanted := range []int64{1, 2, 1} {
								var (
									source     = "MATCH (n:Known) WHERE id(n) = $wanted RETURN id(n)"
									parameters = map[string]any{"wanted": wanted}
									criteria   = []graph.Criteria{
										query.Where(query.And(query.KindIn(query.Node(), graph.StringKind("Known")), query.Equals(query.NodeID(), graph.ID(wanted)))),
										query.Returning(query.NodeID()),
									}
								)
								if mutating {
									source = "MATCH (n:Known) WHERE id(n) = $wanted SET n.marked = $marked RETURN id(n)"
									parameters["marked"] = wanted + 100
									criteria = append(criteria, query.Updatef(func() graph.Criteria {
										return query.SetProperties(query.Node(), map[string]any{"marked": wanted + 100})
									}))
								}
								textIDs, err := queries.text(source, parameters)
								require.NoError(t, err)
								require.Equal(t, []int64{wanted}, textIDs)
								typedIDs, err := queries.typed(criteria...)
								require.NoError(t, err)
								require.Equal(t, textIDs, typedIDs)
							}
						}
						return nil
					})
					require.NoError(t, err)
					assertSQLConsumerPostState(t, fixture, []int64{101, 102})
					require.EqualValues(t, 1, trace.catalogs.Load(), "warm queries must not reload the full catalog")
					require.EqualValues(t, 1, trace.commits.Load())
					require.Zero(t, trace.registrations.Load())
					require.Zero(t, fixture.pool.Stat().AcquiredConns())
				})
			}
		})
	}
}

// TestSQLConsumerPostgresASTIdentity executes same-source typed controls in both cache orders.
func TestSQLConsumerPostgresASTIdentity(t *testing.T) {
	previous := pg.SetOptimizedTranslation(true)
	t.Cleanup(func() { pg.SetOptimizedTranslation(previous) })
	for _, supplied := range []bool{false, true} {
		for _, mutating := range []bool{false, true} {
			for _, reverse := range []bool{false, true} {
				t.Run(fmt.Sprintf("supplied=%t/mutating=%t/reverse=%t", supplied, mutating, reverse), func(t *testing.T) {
					trace := &metadataIntegrationTrace{}
					fixture := newSQLConsumerFixture(t, trace)
					manager := pg.NewSchemaManagerWithTranslationCache(fixture.pool, 0, sqlConsumerCacheEntries)
					err := runSQLConsumerUnit(fixture, manager, supplied, &metadataExternalMutation{}, func(queries sqlConsumerQueries) error {
						var diagnosticSource string
						for index, matches := range []bool{reverse, !reverse, reverse} {
							var predicate graph.Criteria = query.KindIn(query.Node())
							if matches {
								predicate = query.And()
							}
							criteria := []graph.Criteria{query.Where(predicate), query.Returning(query.NodeID()), query.OrderBy(query.NodeID())}
							if mutating {
								criteria = append(criteria, query.Updatef(func() graph.Criteria {
									return query.SetProperties(query.Node(), map[string]any{"marked": int64(index + 1)})
								}))
							}
							builder := query.NewBuilder(nil)
							builder.Apply(criteria...)
							syntax, err := builder.Build(false)
							require.NoError(t, err)
							prepared, err := pg.PrepareQueryAST(syntax)
							require.NoError(t, err)
							if index == 0 {
								diagnosticSource = prepared.Source()
							}
							require.Equal(t, diagnosticSource, prepared.Source())
							ids, err := queries.typed(criteria...)
							require.NoError(t, err)
							if matches {
								require.Equal(t, []int64{1, 2}, ids)
							} else {
								require.Empty(t, ids)
							}
						}
						return nil
					})
					require.NoError(t, err)
					var marked int64
					if mutating {
						marked = 2
						if reverse {
							marked = 3
						}
					}
					assertSQLConsumerPostState(t, fixture, []int64{marked, marked})
					require.EqualValues(t, 1, trace.catalogs.Load())
				})
			}
		}
	}
}

// TestSQLConsumerPostgresMutationBoundary proves injected admission, registration and actual graph commit/rollback.
func TestSQLConsumerPostgresMutationBoundary(t *testing.T) {
	for _, commit := range []bool{false, true} {
		t.Run(fmt.Sprintf("commit=%t", commit), func(t *testing.T) {
			var (
				trace   = &metadataIntegrationTrace{}
				fixture = newSQLConsumerFixture(t, trace)
				manager = pg.NewSchemaManagerWithTranslationCache(fixture.pool, 0, sqlConsumerCacheEntries)
				cause   = errors.New("mutation denied")
				guard   = &metadataExternalMutation{
					err: cause,
				}
			)
			err := runSQLConsumerUnit(fixture, manager, true, guard, func(queries sqlConsumerQueries) error {
				_, err := queries.text(sqlConsumerCreateQuery, map[string]any{"marked": int64(9)})
				require.ErrorIs(t, err, cause)
				require.Zero(t, trace.registrations.Load(), "denied work cannot assert kinds")
				guard.err = nil
				ids, err := queries.text(sqlConsumerCreateQuery, map[string]any{"marked": int64(9)})
				require.NoError(t, err)
				require.Equal(t, []int64{3}, ids)
				require.NotContains(t, manager.GetKindIDsByKind(), int16(2), "registration stays private before SQL commit")
				if !commit {
					return cause
				}
				return nil
			})
			if commit {
				require.NoError(t, err)
				require.Equal(t, graph.StringKind("Fresh"), manager.GetKindIDsByKind()[2])
				assertSQLConsumerPostState(t, fixture, []int64{0, 0, 9})
				require.EqualValues(t, 1, trace.commits.Load())
			} else {
				require.ErrorIs(t, err, cause)
				require.NotContains(t, manager.GetKindIDsByKind(), int16(2))
				assertSQLConsumerPostState(t, fixture, []int64{0, 0})
				require.Zero(t, trace.commits.Load())
				require.EqualValues(t, 1, trace.rollbacks.Load())
			}
			require.EqualValues(t, 1, trace.registrations.Load())
			require.Zero(t, fixture.pool.Stat().AcquiredConns())
		})
	}
}
