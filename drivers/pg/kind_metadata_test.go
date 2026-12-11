package pg

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/pashagolub/pgxmock/v6"
	"github.com/specterops/dawgs/cypher/models/pgsql"
	"github.com/specterops/dawgs/graph"
	"github.com/specterops/dawgs/query"
	"github.com/stretchr/testify/require"
)

const (
	// kindMetadataTestCatalog matches a complete catalog read, not a targeted name lookup.
	kindMetadataTestCatalog = `(?s)select id, name\s+from kind;`

	// kindMetadataTestLookup matches the shared targeted lookup statement.
	kindMetadataTestLookup = `select id, name from kind where name = ANY`

	// kindMetadataTestInsert matches the shared registration statement.
	kindMetadataTestInsert = `(?s)with\s+existing as .*insert into kind`
)

// metadataParityConfig selects the concrete consumer and its initial SQL/catalog state.
type metadataParityConfig struct {
	// supplied uses a leased SQL session instead of the ordinary graph transaction.
	supplied bool

	// isolation is retained by both concrete SQL-state adapters.
	isolation pgx.TxIsoLevel

	// cold exercises supplied-session initialization after SQL has already begun.
	cold bool

	// empty makes the cold catalog authoritative even when it contains no kinds.
	empty bool

	// partial seeds a stale positive without marking the shared catalog initialized.
	partial bool

	// onCatalogRead injects a cache race during cold initialization.
	onCatalogRead func(*SchemaManager)
}

// metadataParityMutation supplies the independent consumer's explicit mutation boundary.
type metadataParityMutation struct {
	// calls counts admitted registrations, including repeated known-kind assertions.
	calls int
}

// Mutate executes the registration once without owning SQL or metadata completion.
func (s *metadataParityMutation) Mutate(work func() error) error {
	s.calls++
	return work()
}

// metadataParityFixture runs identical metadata scenarios over the two concrete consumers.
type metadataParityFixture struct {
	// manager owns the common committed metadata and compilation policy.
	manager *SchemaManager

	// sql counts all metadata I/O and checks statement/binding expectations.
	sql *operationSQL

	// local is the shared implementation retained by either consumer.
	local *transactionKindMapper

	// owner supplies the ordinary graph lifecycle, and is nil for an independent consumer.
	owner *transaction

	// session owns real reusable SQL lifecycle mechanics for the independent consumer.
	session *pooledSQLSession

	// metadata exposes the independent consumer's guarded public metadata operations.
	metadata *SessionMetadata
}

// newMetadataParityFixture binds actual metadata services to an already-established SQL double.
func newMetadataParityFixture(t *testing.T, config metadataParityConfig) metadataParityFixture {
	t.Helper()

	manager := NewSchemaManagerWithOptions(nil, 0, DriverOptions{
		TranslationCacheEntries: operationTestCacheEntries,
	})
	t.Cleanup(func() { manager.parseCache.Close(); manager.compilationCache.Close() })
	if !config.cold {
		require.True(t, manager.kindCache.replace(manager.kindCache.current.Load(), manager.kindCache.requested.Load(),
			map[graph.Kind]int16{graph.StringKind("Known"): operationTestKindID}, false, manager.invalidateKindTranslations))
	}
	if config.partial {
		require.True(t, manager.kindCache.merge(map[graph.Kind]int16{graph.StringKind("Removed"): 99}, manager.kindCache.current.Load().epoch))
	}
	mock, err := pgxmock.NewConn()
	require.NoError(t, err)
	fixture := metadataParityFixture{
		manager: manager,
		sql: &operationSQL{
			PgxConnIface: mock,
		},
	}
	if config.supplied {
		// A non-nil matching pool identity proves the same ownership check used by public acquisition.
		manager.pool = &pgxpool.Pool{}
		fixture.session = newSQLSession(&sqlSessionTestConnection{
			PgxConnIface: mock,
		}, Config{
			Options: pgx.TxOptions{
				IsoLevel: config.isolation,
			},
		})
		fixture.session.pool, fixture.session.tx = manager.pool, fixture.sql
		if config.cold {
			rows := pgxmock.NewRows([]string{"id", "name"})
			if !config.empty {
				rows.AddRow(operationTestKindID, "Known")
			}
			fixture.sql.ExpectQuery(kindMetadataTestCatalog).
				WillReturnRows(rows).RowsWillBeClosed()
			if config.onCatalogRead != nil {
				fixture.sql.onQuery = func() { config.onCatalogRead(manager) }
			}
		}
		metadata, err := manager.BindMetadata(context.Background(), fixture.session, &metadataParityMutation{})
		require.NoError(t, err)
		require.True(t, metadata.shared)
		fixture.metadata, fixture.local = metadata, metadata.mapper
		fixture.sql.onQuery = nil
	} else {
		require.False(t, config.cold, "ordinary cold bootstrap is covered through its autocommit connection")
		fixture.owner = &transaction{
			ctx:           context.Background(),
			schemaManager: manager,
			tx:            fixture.sql,
			isolation:     config.isolation,
		}
		fixture.local = &transactionKindMapper{
			source: metadataTransaction{
				transaction: fixture.owner,
			},
			snapshot: manager.kindCache.current.Load(),
		}
		fixture.owner.kindMapper = fixture.local
	}
	t.Cleanup(func() {
		if fixture.owner != nil {
			if fixture.owner.tx != nil {
				fixture.sql.ExpectRollback()
			}
			fixture.owner.Close()
		} else {
			if fixture.session.tx != nil && !fixture.session.discardConnection {
				fixture.sql.ExpectRollback()
			}
			fixture.session.Release()
		}
		require.NoError(t, mock.ExpectationsWereMet())
	})
	return fixture
}

// mapper retains the independent consumer's mutation and lifetime checks during translation.
func (s metadataParityFixture) mapper() KindMapper {
	if s.metadata != nil {
		return s.metadata
	}
	return s.local
}

// beforeQuery invokes each concrete consumer's normal metadata boundary.
func (s metadataParityFixture) beforeQuery() error {
	if s.metadata != nil {
		return s.metadata.BeforeQuery()
	}

	return s.owner.serviceKinds()
}

// compileText compiles through the public supplied-session or ordinary explicit-mapper path.
func (s metadataParityFixture) compileText(source string, parameters map[string]any) (CompiledQuery, error) {
	if s.metadata != nil {
		return s.metadata.CompileText(source, parameters, operationTestGraphID)
	}
	if err := s.beforeQuery(); err != nil {
		return CompiledQuery{}, err
	}

	return s.manager.CompileTextQuery(context.Background(), source, parameters, operationTestGraphID, s.local)
}

// compileAST exercises the retained typed identity through each consumer's normal entry point.
func (s metadataParityFixture) compileAST(prepared PreparedQuery) (CompiledQuery, error) {
	if s.metadata != nil {
		return s.metadata.CompileAST(prepared, operationTestGraphID)
	}
	if err := s.beforeQuery(); err != nil {
		return CompiledQuery{}, err
	}

	return s.manager.CompilePreparedQuery(context.Background(), prepared, operationTestGraphID, s.local)
}

// commit reports the actual SQL receipt through the consumer's existing completion path.
func (s metadataParityFixture) commit(t *testing.T, commitErr error) {
	t.Helper()

	s.sql.ExpectCommit().WillReturnError(commitErr)
	if s.owner != nil {
		require.ErrorIs(t, s.owner.Commit(), commitErr)
	} else {
		outcome, err := s.session.CommitSQL(context.Background())
		require.ErrorIs(t, err, commitErr)
		require.Equal(t, classifySQLCommit(commitErr), outcome)
	}
}

// TestKindMetadataSharedWarmTemplates proves zero metadata SQL and retained read/mutation text/AST templates for both consumers.
func TestKindMetadataSharedWarmTemplates(t *testing.T) {
	setOptimizedTranslationForTest(t, true)

	for _, supplied := range []bool{false, true} {
		for _, typed := range []bool{false, true} {
			for _, mutation := range []bool{false, true} {
				t.Run(fmt.Sprintf("supplied=%t/typed=%t/mutation=%t", supplied, typed, mutation), func(t *testing.T) {
					fixture := newMetadataParityFixture(t, metadataParityConfig{
						supplied:  supplied,
						isolation: pgx.ReadCommitted,
					})
					base := fixture.local.snapshot
					var first CompiledQuery
					for _, wanted := range []int64{1, 2} {
						var compiled CompiledQuery
						if typed {
							prepared := prepareASTQueryCase(t, query.And(query.KindIn(query.Node(), graph.StringKind("Known")),
								query.Equals(query.NodeID(), graph.ID(wanted))), mutation)
							var err error
							compiled, err = fixture.compileAST(prepared)
							require.NoError(t, err)
						} else {
							source := "MATCH (n:Known) WHERE id(n) = $wanted RETURN n"
							if mutation {
								source = "MATCH (n:Known) WHERE id(n) = $wanted SET n.marked = true RETURN n"
							}
							var err error
							compiled, err = fixture.compileText(source, map[string]any{"wanted": wanted})
							require.NoError(t, err)
						}
						if first.Statement == "" {
							first = compiled
						} else {
							require.Equal(t, first.Statement, compiled.Statement)
							require.NotEqual(t, first.Parameters, compiled.Parameters)
						}
					}
					stats := fixture.manager.compilationCache.Stats()
					require.EqualValues(t, 1, stats.Misses)
					require.EqualValues(t, 1, stats.Hits)
					require.Empty(t, fixture.sql.statements)
					require.Nil(t, fixture.local.kinds)
					require.Nil(t, fixture.local.registeredKinds)
					require.Same(t, base, fixture.local.snapshot)
				})
			}
		}
	}
}

// TestKindMetadataSharedTypedIdentity keeps identical diagnostic text from merging different AST meanings.
func TestKindMetadataSharedTypedIdentity(t *testing.T) {
	setOptimizedTranslationForTest(t, true)

	for _, supplied := range []bool{false, true} {
		for _, mutation := range []bool{false, true} {
			t.Run(fmt.Sprintf("supplied=%t/mutation=%t", supplied, mutation), func(t *testing.T) {
				fixture := newMetadataParityFixture(t, metadataParityConfig{
					supplied: supplied,
				})
				first := prepareASTQueryCase(t, query.KindIn(query.Node()), mutation)
				second := prepareASTQueryCase(t, query.And(), mutation)
				require.Equal(t, first.Source(), second.Source())
				firstSQL, err := fixture.compileAST(first)
				require.NoError(t, err)
				secondSQL, err := fixture.compileAST(second)
				require.NoError(t, err)
				require.NotEqual(t, firstSQL.Statement, secondSQL.Statement)
				repeated, err := fixture.compileAST(first)
				require.NoError(t, err)
				require.Equal(t, firstSQL.Statement, repeated.Statement)
				require.True(t, maps.Equal(firstSQL.Parameters, repeated.Parameters))
				require.EqualValues(t, 2, fixture.manager.compilationCache.Stats().Misses)
				require.EqualValues(t, 1, fixture.manager.compilationCache.Stats().Hits)
				require.Empty(t, fixture.sql.statements)
			})
		}
	}
}

// TestKindMetadataSharedMutationTemplates prevents registrations introduced during translation from entering retained SQL.
func TestKindMetadataSharedMutationTemplates(t *testing.T) {
	setOptimizedTranslationForTest(t, true)

	for _, supplied := range []bool{false, true} {
		t.Run(fmt.Sprintf("supplied=%t", supplied), func(t *testing.T) {
			fixture := newMetadataParityFixture(t, metadataParityConfig{
				supplied: supplied,
			})
			fixture.sql.ExpectQuery(kindMetadataTestInsert).WithArgs(pgx.NamedArgs{"name": "Fresh"}).
				WillReturnRows(pgxmock.NewRows([]string{"id"}).AddRow(int16(12))).RowsWillBeClosed()
			first, err := fixture.compileText("CREATE (n:Fresh {wanted: $wanted}) RETURN n", map[string]any{"wanted": int64(1)})
			require.NoError(t, err)
			second, err := fixture.compileText("CREATE (n:Fresh {wanted: $wanted}) RETURN n", map[string]any{"wanted": int64(2)})
			require.NoError(t, err)
			require.Equal(t, first.Statement, second.Statement)
			require.NotEqual(t, first.Parameters, second.Parameters)
			require.Zero(t, fixture.manager.compilationCache.Stats().Insertions)
			require.NotContains(t, fixture.manager.GetKindIDsByKind(), int16(12))
			require.Len(t, fixture.sql.statements, 1)
			fixture.commit(t, nil)
			require.Equal(t, graph.StringKind("Fresh"), fixture.manager.GetKindIDsByKind()[12])
		})
	}
}

// TestKindMetadataSharedLookupsAndCompletion preserves targeted misses, memory-only decoding and private-delta publication.
func TestKindMetadataSharedLookupsAndCompletion(t *testing.T) {
	for _, supplied := range []bool{false, true} {
		for _, reject := range []bool{false, true} {
			t.Run(fmt.Sprintf("supplied=%t/reject=%t", supplied, reject), func(t *testing.T) {
				fixture := newMetadataParityFixture(t, metadataParityConfig{
					supplied:  supplied,
					isolation: pgx.ReadCommitted,
				})
				mapper := fixture.mapper()
				known, learned, missing, registered := graph.StringKind("Known"), graph.StringKind("Learned"), graph.StringKind("Missing"), graph.StringKind("Registered")
				fixture.sql.ExpectQuery(kindMetadataTestLookup).
					WithArgs(pgx.NamedArgs{"names": []string{"Learned", "Missing"}}).
					WillReturnRows(pgxmock.NewRows([]string{"id", "name"}).AddRow(int16(8), "Learned")).RowsWillBeClosed()
				_, err := mapper.MapKinds(context.Background(), graph.Kinds{known, learned, missing, learned})
				var absent *pgsql.MissingKindsError
				require.ErrorAs(t, err, &absent)
				require.Equal(t, []int16{operationTestKindID, 8, 8}, absent.KindIDs)
				require.Equal(t, graph.Kinds{missing}, absent.Kinds)
				fixture.sql.ExpectQuery(kindMetadataTestLookup).WithArgs(pgx.NamedArgs{"names": []string{"Missing"}}).
					WillReturnRows(pgxmock.NewRows([]string{"id", "name"})).RowsWillBeClosed()
				_, err = mapper.MapKind(context.Background(), missing)
				require.ErrorAs(t, err, &absent, "negative lookups are never cached")

				fixture.sql.ExpectQuery(kindMetadataTestInsert).WithArgs(pgx.NamedArgs{"name": "Registered"}).
					WillReturnRows(pgxmock.NewRows([]string{"id"})).RowsWillBeClosed()
				fixture.sql.ExpectQuery(kindMetadataTestInsert).WithArgs(pgx.NamedArgs{"name": "Registered"}).
					WillReturnRows(pgxmock.NewRows([]string{"id"}).AddRow(int16(9))).RowsWillBeClosed()
				ids, err := mapper.AssertKinds(context.Background(), graph.Kinds{registered, registered, known})
				require.NoError(t, err)
				require.Equal(t, []int16{9, 9, operationTestKindID}, ids)
				before := len(fixture.sql.statements)
				kinds, err := mapper.MapKindIDs(context.Background(), []int16{8, 9, operationTestKindID})
				require.NoError(t, err)
				require.Equal(t, graph.Kinds{learned, registered, known}, kinds)
				_, err = mapper.MapKindID(context.Background(), 99)
				require.ErrorContains(t, err, "unable to map kind id: 99")
				require.Len(t, fixture.sql.statements, before)
				require.NotContains(t, fixture.manager.GetKindIDsByKind(), int16(8))
				require.NotContains(t, fixture.manager.GetKindIDsByKind(), int16(9))
				require.True(t, fixture.local.bypassTranslations())

				var commitErr error
				if reject {
					commitErr = pgx.ErrTxCommitRollback
				}
				fixture.commit(t, commitErr)
				require.Equal(t, !reject, fixture.manager.GetKindIDsByKind()[8] == learned)
				require.Equal(t, !reject, fixture.manager.GetKindIDsByKind()[9] == registered)
			})
		}
	}
}

// TestKindMetadataSharedAdoption exercises compatible changes, destructive READ COMMITTED revalidation and stable reconciliation identically.
func TestKindMetadataSharedAdoption(t *testing.T) {
	for _, supplied := range []bool{false, true} {
		for _, isolation := range []pgx.TxIsoLevel{pgx.ReadCommitted, pgx.RepeatableRead, pgx.Serializable} {
			t.Run(fmt.Sprintf("supplied=%t/%s", supplied, isolation), func(t *testing.T) {
				fixture := newMetadataParityFixture(t, metadataParityConfig{
					supplied:  supplied,
					isolation: isolation,
				})
				known, registered, added := graph.StringKind("Known"), graph.StringKind("Registered"), graph.StringKind("Added")
				fixture.local.learn(graph.StringKind("Learned"), 8)
				fixture.local.register(registered, 9)
				fixture.local.hasUncommittedKinds = true
				require.True(t, fixture.manager.kindCache.merge(map[graph.Kind]int16{added: 10}, fixture.local.base().epoch))
				require.NoError(t, fixture.beforeQuery())
				require.Empty(t, fixture.sql.statements)
				require.Contains(t, fixture.local.kinds, graph.StringKind("Learned"))

				cache := fixture.manager.kindCache
				require.True(t, cache.replace(cache.current.Load(), cache.requested.Load(),
					map[graph.Kind]int16{known: 4, added: 10}, false, fixture.manager.invalidateKindTranslations))
				if isolation == pgx.ReadCommitted {
					fixture.sql.ExpectQuery(kindMetadataTestLookup).WithArgs(pgx.NamedArgs{"names": []string{"Registered"}}).
						WillReturnRows(pgxmock.NewRows([]string{"id", "name"}).AddRow(int16(11), "Registered")).RowsWillBeClosed()
				} else {
					_, err := fixture.mapper().MapKindID(context.Background(), 4)
					require.Error(t, err, "decoding cannot adopt a replacement ID from a newer epoch")
					require.Empty(t, fixture.sql.statements)
					fixture.sql.ExpectQuery(kindMetadataTestCatalog).
						WillReturnRows(pgxmock.NewRows([]string{"id", "name"}).AddRow(operationTestKindID, "Known").AddRow(int16(9), "Registered")).RowsWillBeClosed()
				}
				require.NoError(t, fixture.beforeQuery())
				id, err := fixture.mapper().MapKind(context.Background(), known)
				require.NoError(t, err)
				if isolation == pgx.ReadCommitted {
					require.EqualValues(t, 4, id)
					require.EqualValues(t, 11, fixture.local.registeredKinds[registered])
				} else {
					require.Equal(t, operationTestKindID, id)
					require.True(t, fixture.local.privateCatalog)
				}
				require.True(t, fixture.local.bypassTranslations())
				require.Len(t, fixture.sql.statements, 1)
				fixture.commit(t, nil)
				require.NotContains(t, fixture.manager.GetKindIDsByKind(), int16(9), "old registrations remain fenced")
				require.NotContains(t, fixture.manager.GetKindIDsByKind(), int16(11))
				require.Equal(t, known, fixture.manager.GetKindIDsByKind()[4])
			})
		}
	}
}

// TestKindMetadataColdSessionSeparatesCommittedCatalogAndPrivateDeltas tests safe bootstrap, completion fences and warm follow-up binding.
func TestKindMetadataColdSessionSeparatesCommittedCatalogAndPrivateDeltas(t *testing.T) {
	setOptimizedTranslationForTest(t, true)

	for _, completion := range []string{"success", "rejected", "unknown", "fenced"} {
		t.Run(completion, func(t *testing.T) {
			fixture := newMetadataParityFixture(t, metadataParityConfig{
				supplied:  true,
				isolation: pgx.ReadCommitted,
				cold:      true,
			})
			require.Equal(t, graph.StringKind("Known"), fixture.manager.GetKindIDsByKind()[operationTestKindID])
			require.True(t, fixture.manager.kindCache.current.Load().loaded)
			_, err := fixture.metadata.CompileText("MATCH (n:Known) RETURN n", nil, operationTestGraphID)
			require.NoError(t, err)
			require.EqualValues(t, 1, fixture.manager.compilationCache.Stats().Insertions)
			fixture.sql.ExpectQuery(kindMetadataTestInsert).WithArgs(pgx.NamedArgs{"name": "Private"}).
				WillReturnRows(pgxmock.NewRows([]string{"id"}).AddRow(int16(12))).RowsWillBeClosed()
			_, err = fixture.metadata.AssertKinds(context.Background(), graph.Kinds{graph.StringKind("Private")})
			require.NoError(t, err)
			if completion == "fenced" {
				fixture.manager.invalidateKindMetadata()
			}
			var commitErr error
			switch completion {
			case "rejected":
				commitErr = pgx.ErrTxCommitRollback
			case "unknown":
				commitErr = errors.New("connection lost during commit")
			}
			fixture.commit(t, commitErr)
			require.True(t, fixture.manager.kindCache.current.Load().loaded, "committed bootstrap survives rollback and uncertainty fences")
			require.Equal(t, graph.StringKind("Known"), fixture.manager.GetKindIDsByKind()[operationTestKindID])
			require.Equal(t, completion == "success", fixture.manager.GetKindIDsByKind()[12] == graph.StringKind("Private"))
			require.Len(t, fixture.sql.statements, 2)
			if completion == "success" {
				next := newSQLSession(&sqlSessionTestConnection{
					PgxConnIface: fixture.sql,
				}, Config{})
				next.pool, next.tx = fixture.manager.pool, fixture.sql
				metadata, err := fixture.manager.BindMetadata(context.Background(), next, nil)
				require.NoError(t, err)
				require.Same(t, fixture.manager.kindCache.current.Load(), metadata.mapper.snapshot)
				for range 2 {
					_, err := metadata.CompileText("MATCH (n:Known) RETURN n", nil, operationTestGraphID)
					require.NoError(t, err)
				}
				require.EqualValues(t, 1, fixture.manager.compilationCache.Stats().Insertions)
				require.EqualValues(t, 2, fixture.manager.compilationCache.Stats().Hits)
				require.Len(t, fixture.sql.statements, 2, "warm binding and compilation add no catalog read")
				fixture.sql.ExpectRollback()
				next.Release()
			}
		})
	}
}

// TestKindMetadataColdCatalogValidation covers empty catalogs, stale partial positives and races during the first SQL read.
func TestKindMetadataColdCatalogValidation(t *testing.T) {
	for _, scenario := range []string{"empty", "partial", "invalidation", "publication"} {
		t.Run(scenario, func(t *testing.T) {
			config := metadataParityConfig{
				supplied:  true,
				cold:      true,
				isolation: pgx.RepeatableRead,
			}
			switch scenario {
			case "empty":
				config.empty = true
			case "partial":
				config.partial = true
			case "invalidation":
				config.onCatalogRead = func(manager *SchemaManager) { manager.invalidateKindMetadata() }
			case "publication":
				config.onCatalogRead = func(manager *SchemaManager) {
					require.True(t, manager.kindCache.merge(map[graph.Kind]int16{graph.StringKind("Concurrent"): 12}, manager.kindCache.current.Load().epoch))
				}
			}
			fixture := newMetadataParityFixture(t, config)
			raced := scenario == "invalidation" || scenario == "publication"
			require.Equal(t, raced, fixture.local.privateCatalog)
			require.Equal(t, !raced, fixture.manager.kindCache.current.Load().loaded)
			require.NotContains(t, fixture.local.snapshot.kinds, graph.StringKind("Removed"))
			require.NotContains(t, fixture.manager.GetKindIDsByKind(), int16(99))
			if scenario == "empty" {
				require.Empty(t, fixture.local.snapshot.kinds)
			} else {
				kind, err := fixture.metadata.MapKindID(context.Background(), operationTestKindID)
				require.NoError(t, err)
				require.Equal(t, graph.StringKind("Known"), kind)
			}
			fixture.commit(t, nil)
			if raced {
				require.True(t, fixture.manager.kindCache.pending(), "a raced read cannot acknowledge the newer signal")
				require.NotContains(t, fixture.manager.GetKindIDsByKind(), operationTestKindID)
			}
			if scenario == "publication" {
				require.Equal(t, graph.StringKind("Concurrent"), fixture.manager.GetKindIDsByKind()[12])
			}
			require.Len(t, fixture.sql.statements, 1)
		})
	}
}

// TestKindMetadataLateAndForeignSessionsStayPrivate rejects shared reuse when SQL snapshot or pool provenance is unverifiable.
func TestKindMetadataLateAndForeignSessionsStayPrivate(t *testing.T) {
	setOptimizedTranslationForTest(t, true)

	for _, scenario := range []string{"late_query", "late_exec", "foreign_pool", "custom_begin"} {
		t.Run(scenario, func(t *testing.T) {
			fixture := newMetadataParityFixture(t, metadataParityConfig{
				supplied:  true,
				isolation: pgx.RepeatableRead,
			})
			manager := fixture.manager
			switch scenario {
			case "late_query":
				fixture.sql.ExpectQuery("select 1").WillReturnRows(pgxmock.NewRows([]string{"value"}).AddRow(int32(1))).RowsWillBeClosed()
				rows, err := fixture.session.QuerySQL(context.Background(), "select 1")
				require.NoError(t, err)
				rows.Close()
			case "late_exec":
				fixture.sql.ExpectExec("select 1").WillReturnResult(pgconn.NewCommandTag("SELECT 1"))
				_, err := fixture.session.ExecSQL(context.Background(), "select 1")
				require.NoError(t, err)
			case "foreign_pool":
				manager = NewSchemaManagerWithOptions(nil, 0, DriverOptions{
					TranslationCacheEntries: operationTestCacheEntries,
				})
				t.Cleanup(func() { manager.parseCache.Close(); manager.compilationCache.Close() })
				require.True(t, manager.kindCache.merge(map[graph.Kind]int16{graph.StringKind("Known"): operationTestKindID}, 0))
			case "custom_begin":
				fixture.session.config.Options.BeginQuery = "begin isolation level repeatable read"
			}
			fixture.sql.ExpectQuery(kindMetadataTestCatalog).
				WillReturnRows(pgxmock.NewRows([]string{"id", "name"}).AddRow(int16(42), "Known")).RowsWillBeClosed()
			private, err := manager.BindMetadata(context.Background(), fixture.session, nil)
			require.NoError(t, err)
			require.False(t, private.shared)
			require.True(t, private.mapper.privateCatalog)
			id, err := private.MapKind(context.Background(), graph.StringKind("Known"))
			require.NoError(t, err)
			require.EqualValues(t, 42, id)
			for range 2 {
				_, err := private.CompileText("MATCH (n:Known) RETURN n", nil, operationTestGraphID)
				require.NoError(t, err)
			}
			require.Zero(t, manager.compilationCache.Stats().Insertions)
			require.Equal(t, graph.StringKind("Known"), manager.GetKindIDsByKind()[operationTestKindID])
			require.NotContains(t, manager.GetKindIDsByKind(), int16(42))
		})
	}
}

// TestKindMetadataSharedAdoptionFailures leave both consumers' snapshots and private deltas intact after failed reconciliation.
func TestKindMetadataSharedAdoptionFailures(t *testing.T) {
	for _, supplied := range []bool{false, true} {
		for _, isolation := range []pgx.TxIsoLevel{pgx.ReadCommitted, pgx.RepeatableRead} {
			t.Run(fmt.Sprintf("supplied=%t/%s", supplied, isolation), func(t *testing.T) {
				fixture := newMetadataParityFixture(t, metadataParityConfig{
					supplied:  supplied,
					isolation: isolation,
				})
				fixture.local.learn(graph.StringKind("Learned"), 8)
				fixture.local.register(graph.StringKind("Registered"), 9)
				fixture.local.hasUncommittedKinds = true
				original := fixture.local.snapshot
				fixture.manager.invalidateKindMetadata()
				failure := errors.New("catalog unavailable")
				statement := kindMetadataTestLookup
				if stableSnapshotIsolation(isolation) {
					statement = kindMetadataTestCatalog
				}
				expected := fixture.sql.ExpectQuery(statement)
				if isolation == pgx.ReadCommitted {
					expected.WithArgs(pgx.NamedArgs{"names": []string{"Registered"}})
				}
				expected.WillReturnError(failure)
				require.ErrorIs(t, fixture.beforeQuery(), failure)
				require.Same(t, original, fixture.local.snapshot)
				require.EqualValues(t, 8, fixture.local.kinds[graph.StringKind("Learned")])
				require.EqualValues(t, 9, fixture.local.registeredKinds[graph.StringKind("Registered")])
				require.False(t, fixture.local.privateCatalog)
			})
		}
	}
}

// TestKindMetadataSharedDecodingNeverRefreshes keeps active stream decoding memory-only through invalidation.
func TestKindMetadataSharedDecodingNeverRefreshes(t *testing.T) {
	for _, supplied := range []bool{false, true} {
		t.Run(fmt.Sprintf("supplied=%t", supplied), func(t *testing.T) {
			fixture := newMetadataParityFixture(t, metadataParityConfig{
				supplied:  supplied,
				isolation: pgx.RepeatableRead,
			})
			fixture.sql.ExpectQuery("select kinds").
				WillReturnRows(pgxmock.NewRows([]string{"kinds"}).AddRow([]int16{operationTestKindID})).RowsWillBeClosed()
			var result graph.Result
			if supplied {
				result = (sessionMetadataQuery{
					metadata: fixture.metadata,
				}).Raw("select kinds", nil)
			} else {
				result = fixture.owner.raw("select kinds", nil)
			}
			fixture.manager.invalidateKindMetadata()
			require.True(t, result.Next())
			var kinds graph.Kinds
			require.NoError(t, result.Scan(&kinds))
			require.Equal(t, graph.Kinds{graph.StringKind("Known")}, kinds)
			require.Len(t, fixture.sql.statements, 1)
			result.Close()
			require.NoError(t, result.Error())
			fixture.sql.ExpectQuery(kindMetadataTestCatalog).
				WillReturnRows(pgxmock.NewRows([]string{"id", "name"}).AddRow(operationTestKindID, "Known")).RowsWillBeClosed()
			require.NoError(t, fixture.beforeQuery())
			require.Len(t, fixture.sql.statements, 2, "reconciliation waits until the row stream is closed")
		})
	}
}

// TestKindMetadataColdGateHonorsCancellationAndInitialization preserves the common cold-refresh ownership protocol.
func TestKindMetadataColdGateHonorsCancellationAndInitialization(t *testing.T) {
	manager := testKindManager(t)
	mapper := &transactionKindMapper{
		source: metadataTransaction{
			transaction: &transaction{
				schemaManager: manager,
			},
		},
	}
	require.True(t, manager.kindCache.tryLockRefresh())
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	require.ErrorIs(t, mapper.initializeCatalog(ctx), context.Canceled)
	require.True(t, manager.kindCache.replace(manager.kindCache.current.Load(), manager.kindCache.requested.Load(),
		map[graph.Kind]int16{graph.StringKind("Known"): operationTestKindID}, false, manager.invalidateKindTranslations))
	manager.kindCache.unlockRefresh()
	require.NoError(t, mapper.initializeCatalog(context.Background()), "a preceding initializer's catalog requires no second read")
	require.Same(t, manager.kindCache.current.Load(), mapper.snapshot)
}

// TestKindMetadataSessionLifecycleRejectsLateWork prevents metadata from using a SQL unit before manual completion catches up.
func TestKindMetadataSessionLifecycleRejectsLateWork(t *testing.T) {
	for _, completion := range []string{"commit", "finish", "release", "uncertain"} {
		t.Run(completion, func(t *testing.T) {
			fixture := newMetadataParityFixture(t, metadataParityConfig{
				supplied: true,
			})
			expected := ErrMetadataFinished
			switch completion {
			case "commit":
				fixture.sql.ExpectCommit()
				_, err := fixture.session.CommitSQL(context.Background())
				require.NoError(t, err)
			case "finish":
				fixture.sql.ExpectRollback()
				fixture.session.FinishSQL()
			case "release":
				fixture.sql.ExpectRollback()
				fixture.session.Release()
			case "uncertain":
				fixture.session.discardConnection = true
				expected = ErrSQLSessionUncertain
			}
			require.ErrorIs(t, fixture.metadata.BeforeQuery(), expected)
			_, err := fixture.metadata.MapKind(context.Background(), graph.StringKind("Known"))
			require.ErrorIs(t, err, expected)
			_, err = fixture.metadata.CompileText("MATCH (n) RETURN n", nil, operationTestGraphID)
			require.ErrorIs(t, err, expected)
			_, err = fixture.manager.BindMetadata(context.Background(), fixture.session, nil)
			require.ErrorIs(t, err, expected)
			require.Empty(t, fixture.sql.statements)
		})
	}
	manager := testKindManager(t)
	var absent *pooledSQLSession
	_, err := manager.BindMetadata(context.Background(), absent, nil)
	require.ErrorIs(t, err, ErrMetadataSessionRequired)
}
