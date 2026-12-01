package pg

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/pashagolub/pgxmock/v6"
	"github.com/specterops/dawgs/cypher/frontend"
	"github.com/specterops/dawgs/drivers/pg/model"
	"github.com/specterops/dawgs/graph"
	"github.com/specterops/dawgs/query"
	"github.com/stretchr/testify/require"
)

const (
	// operationTestGraphID separates graph-target resolution from the default fixture.
	operationTestGraphID int32 = 7

	// operationTestKindID is the committed kind used by warm compilation controls.
	operationTestKindID int16 = 3

	// operationTestCacheEntries retains both text and typed compilation controls.
	operationTestCacheEntries = 8

	// operationTestGraphLookup matches a graph lookup, excluding partition inspection.
	operationTestGraphLookup = `(?s)select id\s+from graph`

	// operationTestPartitionLookup matches read-only partition index inspection.
	operationTestPartitionLookup = `(?s)select indexdef\s+from pg_indexes`
)

// operationFixture exercises ordinary PostgreSQL mechanics without a pool or topology runtime.
type operationFixture struct {
	// tx is the actual community transaction whose semantics extraction must preserve.
	tx *transaction

	// sql makes unexpected metadata reads, writes and duplicate commits fail.
	sql *operationSQL
}

// operationSQL counts attempted I/O even when a caller ignores an unexpected mock error.
type operationSQL struct {
	// PgxConnIface supplies statement, transaction and result expectations.
	pgxmock.PgxConnIface

	// statements records every attempted query or command in execution order.
	statements []string

	// onQuery injects metadata publication races while a SQL read is outside cache locks.
	onQuery func()
}

// TestQueryHasShortestPath verifies the SQL workspace gate uses actual match
// patterns, including in both the intermediate and final multipart parts.
func TestQueryHasShortestPath(t *testing.T) {
	for _, test := range []struct {
		// source contains either path syntax or an identifier with the same spelling.
		source string

		// needsWorkspace identifies a parsed shortest-path pattern.
		needsWorkspace bool
	}{
		{
			source: "MATCH (n:`shortestPath`) RETURN n",
		},
		{
			source:         "MATCH p = shortestPath((a)-[*1..2]->(b)) RETURN p",
			needsWorkspace: true,
		},
		{
			source:         "MATCH p = allShortestPaths((a)-[*1..2]->(b)) WITH p RETURN p",
			needsWorkspace: true,
		},
		{
			source:         "MATCH (a) WITH a MATCH p = shortestPath((a)-[*1..2]->(b)) RETURN p",
			needsWorkspace: true,
		},
	} {
		t.Run(test.source, func(t *testing.T) {
			parsed, err := frontend.ParseCypher(frontend.NewContext(), test.source)
			require.NoError(t, err)
			require.Equal(t, test.needsWorkspace, queryHasShortestPath(parsed))
		})
	}
	require.False(t, queryHasShortestPath(nil))
}

// Query counts row-producing SQL before checking the expected statement.
func (s *operationSQL) Query(ctx context.Context, statement string, arguments ...any) (pgx.Rows, error) {
	s.statements = append(s.statements, statement)
	if s.onQuery != nil {
		s.onQuery()
	}
	return s.PgxConnIface.Query(ctx, statement, arguments...)
}

// QueryRow counts single-row SQL before forwarding to the expectation double.
func (s *operationSQL) QueryRow(ctx context.Context, statement string, arguments ...any) pgx.Row {
	s.statements = append(s.statements, statement)
	return s.PgxConnIface.QueryRow(ctx, statement, arguments...)
}

// Exec counts non-row SQL so an ignored schema write cannot escape a no-I/O assertion.
func (s *operationSQL) Exec(ctx context.Context, statement string, arguments ...any) (pgconn.CommandTag, error) {
	s.statements = append(s.statements, statement)
	return s.PgxConnIface.Exec(ctx, statement, arguments...)
}

// newOperationFixture starts with an initialized committed catalog and no graph target.
func newOperationFixture(t *testing.T) operationFixture {
	t.Helper()

	manager := NewSchemaManagerWithOptions(nil, 0, DriverOptions{
		TranslationCacheEntries: operationTestCacheEntries,
	})
	t.Cleanup(func() {
		manager.parseCache.Close()
		manager.compilationCache.Close()
	})
	require.True(t, manager.kindCache.replace(manager.kindCache.current.Load(), manager.kindCache.requested.Load(),
		map[graph.Kind]int16{graph.StringKind("Known"): operationTestKindID}, false, manager.invalidateKindTranslations))

	sql, err := pgxmock.NewConn()
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, sql.ExpectationsWereMet()) })
	trackedSQL := &operationSQL{
		PgxConnIface: sql,
	}
	tx, err := newTransactionWrapper(context.Background(), nil, manager, &Config{}, false)
	require.NoError(t, err)
	tx.tx = trackedSQL

	return operationFixture{
		tx:  tx,
		sql: trackedSQL,
	}
}

// expectGraphLookup requires one graph read and both partition descriptions, with no schema writes.
func (s operationFixture) expectGraphLookup(name string, id int32) {
	s.sql.ExpectQuery(operationTestGraphLookup).
		WithArgs(pgx.NamedArgs{"name": name}).
		WillReturnRows(pgxmock.NewRows([]string{"id"}).AddRow(id)).RowsWillBeClosed()
	for _, table := range []string{model.NodePartitionTableName(id), model.EdgePartitionTableName(id)} {
		s.sql.ExpectQuery(operationTestPartitionLookup).
			WithArgs(pgx.NamedArgs{"tablename": table}).
			WillReturnRows(pgxmock.NewRows([]string{"indexdef"})).RowsWillBeClosed()
	}
}

// TestOperationGraphTargetsResolveLazily characterizes deferred lookup, resolution reuse and explicit reselection.
func TestOperationGraphTargetsResolveLazily(t *testing.T) {
	fixture := newOperationFixture(t)
	fixture.tx.WithGraph(graph.Graph{
		Name: "unused_missing",
	})
	require.Empty(t, fixture.sql.statements, "assigning an unused target performs no SQL")
	require.Same(t, fixture.tx, fixture.tx.WithGraph(graph.Graph{
		Name: "selected",
	}))
	require.Empty(t, fixture.sql.statements)
	fixture.expectGraphLookup("selected", operationTestGraphID)

	first, err := fixture.tx.getTargetGraph()
	require.NoError(t, err)
	require.Equal(t, "selected", first.Name)
	require.Equal(t, operationTestGraphID, first.ID)
	repeated, err := fixture.tx.getTargetGraph()
	require.NoError(t, err)
	require.Equal(t, first, repeated, "a resolved target requires no second metadata lookup")
	require.Len(t, fixture.sql.statements, 3, "resolution reads one graph and two partitions exactly once")

	fixture.tx.WithGraph(graph.Graph{
		Name: "selected",
	})
	fixture.expectGraphLookup("selected", operationTestGraphID+1)
	reselected, err := fixture.tx.getTargetGraph()
	require.NoError(t, err)
	require.Equal(t, operationTestGraphID+1, reselected.ID, "explicit reselection clears the resolved definition")
	require.Len(t, fixture.sql.statements, 6)
}

// TestOperationGraphDefaultAndMissingTargets preserves default lookup and missing-target error timing.
func TestOperationGraphDefaultAndMissingTargets(t *testing.T) {
	fixture := newOperationFixture(t)
	_, err := fixture.tx.getTargetGraph()
	require.ErrorContains(t, err, "driver operation requires a graph target to be set")

	defaultGraph := model.Graph{
		ID:   operationTestGraphID,
		Name: "default",
	}
	fixture.tx.schemaManager.setDefaultGraph(defaultGraph, graph.Graph{
		Name: defaultGraph.Name,
	})
	selected, err := fixture.tx.getTargetGraph()
	require.NoError(t, err)
	require.Equal(t, defaultGraph, selected, "the configured default needs no graph SQL")
	require.Empty(t, fixture.sql.statements)

	for _, name := range []string{"missing", ""} {
		fixture.tx.WithGraph(graph.Graph{
			Name: name,
		})
		fixture.sql.ExpectQuery(operationTestGraphLookup).
			WithArgs(pgx.NamedArgs{"name": name}).
			WillReturnRows(pgxmock.NewRows([]string{"id"})).RowsWillBeClosed()
		_, err := fixture.tx.getTargetGraph()
		require.ErrorIs(t, err, pgx.ErrNoRows, "an explicit empty or missing name cannot select the default")
	}
}

// TestOperationGraphLookupDoesNotSelectTarget distinguishes metadata lookup from WithGraph selection.
func TestOperationGraphLookupDoesNotSelectTarget(t *testing.T) {
	fixture := newOperationFixture(t)
	fixture.tx.WithGraph(graph.Graph{
		Name: "target",
	})
	fixture.expectGraphLookup("lookup_only", operationTestGraphID+1)
	lookedUp, err := fixture.tx.schemaManager.SelectGraph(fixture.tx, "lookup_only")
	require.NoError(t, err)
	require.Equal(t, "lookup_only", lookedUp.Name)

	fixture.expectGraphLookup("target", operationTestGraphID)
	selected, err := fixture.tx.getTargetGraph()
	require.NoError(t, err)
	require.Equal(t, "target", selected.Name, "looking up metadata does not change or resolve the pending target")
}

// TestOperationLazyBuildersUseTheCurrentTarget keeps graph resolution at builder execution time.
func TestOperationLazyBuildersUseTheCurrentTarget(t *testing.T) {
	fixture := newOperationFixture(t)
	fixture.tx.WithGraph(graph.Graph{
		Name: "unused_missing",
	})
	nodes, relationships := fixture.tx.Nodes(), fixture.tx.Relationships()
	require.Empty(t, fixture.sql.statements, "constructing builders performs no graph lookup")
	fixture.tx.WithGraph(graph.Graph{
		Name: "current",
	})
	fixture.expectGraphLookup("current", operationTestGraphID)
	fixture.sql.ExpectQuery(`(?s)select.*count\(.*from node`).
		WillReturnRows(pgxmock.NewRows([]string{"count"}).AddRow(int64(2))).RowsWillBeClosed()
	count, err := nodes.Count()
	require.NoError(t, err)
	require.EqualValues(t, 2, count)

	fixture.sql.ExpectQuery(`(?s)select.*count\(.*from edge`).
		WillReturnRows(pgxmock.NewRows([]string{"count"}).AddRow(int64(3))).RowsWillBeClosed()
	count, err = relationships.Count()
	require.NoError(t, err)
	require.EqualValues(t, 3, count, "both builders retain the same current target and resolved metadata")
	require.Len(t, fixture.sql.statements, 5, "two graph queries share one three-statement graph lookup")
}

// TestOperationQueryAndRawStages preserves parsing and graph requirements while Raw bypasses Cypher processing.
func TestOperationQueryAndRawStages(t *testing.T) {
	fixture := newOperationFixture(t)
	invalid := fixture.tx.Query("MATCH (", nil)
	require.Error(t, invalid.Error())
	require.NotContains(t, invalid.Error().Error(), "graph target", "syntax fails before graph resolution")
	invalid.Close()
	missing := fixture.tx.Query("MATCH (n) RETURN n", nil)
	require.ErrorContains(t, missing.Error(), "driver operation requires a graph target to be set")
	missing.Close()
	require.Empty(t, fixture.sql.statements)

	fixture.sql.ExpectQuery(`select @number::bigint`).WithArgs(pgx.NamedArgs{"number": int64(4)}).
		WillReturnRows(pgxmock.NewRows([]string{"number"}).AddRow(int64(4))).RowsWillBeClosed()
	raw := fixture.tx.Raw("select @number::bigint", map[string]any{"number": int64(4)})
	defer raw.Close()
	require.True(t, raw.Next())
	var number int64
	require.NoError(t, raw.Scan(&number))
	require.EqualValues(t, 4, number)
	require.NoError(t, raw.Error(), "ordinary Raw neither parses Cypher nor requires a graph target")
}

// TestOperationQueryBoundaryErrorOrder preserves entry-point-specific graph and metadata failure timing.
func TestOperationQueryBoundaryErrorOrder(t *testing.T) {
	for _, entry := range []string{"text", "typed", "invalid_text"} {
		t.Run(entry, func(t *testing.T) {
			fixture := newOperationFixture(t)
			fixture.tx.isolation = pgx.RepeatableRead
			fixture.tx.schemaManager.kindCache.fence()
			metadataErr := errors.New("snapshot catalog unavailable")
			if entry == "text" {
				fixture.sql.ExpectQuery("select id, name from kind").WillReturnError(metadataErr)
			}

			switch entry {
			case "text":
				result := fixture.tx.Query("MATCH (n) RETURN n", nil)
				defer result.Close()
				require.ErrorIs(t, result.Error(), metadataErr, "text services metadata before requiring a graph")
				require.Len(t, fixture.sql.statements, 1)
			case "typed":
				_, err := fixture.tx.Nodes().Count()
				require.ErrorContains(t, err, "driver operation requires a graph target to be set")
				require.Empty(t, fixture.sql.statements, "typed execution resolves its graph before servicing metadata")
			case "invalid_text":
				result := fixture.tx.Query("MATCH (", nil)
				defer result.Close()
				require.Error(t, result.Error())
				require.Empty(t, fixture.sql.statements, "text parsing fails before metadata work")
			}
		})
	}
}

// TestOperationWarmCompilationUsesCommittedMetadata measures read and mutation template reuse without metadata SQL.
func TestOperationWarmCompilationUsesCommittedMetadata(t *testing.T) {
	setOptimizedTranslationForTest(t, true)

	for _, typed := range []bool{false, true} {
		for _, mutation := range []bool{false, true} {
			t.Run(fmt.Sprintf("typed=%t/mutation=%t", typed, mutation), func(t *testing.T) {
				fixture := newOperationFixture(t)
				manager := fixture.tx.schemaManager
				var first CompiledQuery
				for _, wanted := range []int64{1, 2} {
					require.NoError(t, fixture.tx.serviceKinds())
					var compiled CompiledQuery
					if typed {
						prepared := prepareASTQueryCase(t, query.And(query.KindIn(query.Node(), graph.StringKind("Known")),
							query.Equals(query.NodeID(), graph.ID(wanted))), mutation)
						var err error
						compiled, err = manager.CompilePreparedQuery(context.Background(), prepared, operationTestGraphID, fixture.tx.kindMapper)
						require.NoError(t, err)
					} else {
						source := "MATCH (n:Known) WHERE id(n) = $wanted RETURN n"
						if mutation {
							source = "MATCH (n:Known) WHERE id(n) = $wanted SET n.marked = true RETURN n"
						}
						bindings := map[string]any{"wanted": wanted}
						var err error
						compiled, err = manager.CompileTextQuery(context.Background(), source, bindings, operationTestGraphID, fixture.tx.kindMapper)
						require.NoError(t, err)
						require.Equal(t, map[string]any{"wanted": wanted}, bindings)
					}
					if first.Statement == "" {
						first = compiled
					} else {
						require.Equal(t, first.Statement, compiled.Statement)
						require.NotEqual(t, first.Parameters, compiled.Parameters)
					}
				}
				require.EqualValues(t, 1, manager.compilationCache.Stats().Misses)
				require.EqualValues(t, 1, manager.compilationCache.Stats().Hits)
				require.Nil(t, fixture.tx.kindMapper.kinds, "warm work allocates no learned-kind overlay")
				require.False(t, fixture.tx.kindMapper.bypassTranslations())
				require.Empty(t, fixture.sql.statements, "compilation from warm committed kinds performs no SQL")
			})
		}
	}
}

// TestOperationMetadataCompletionFollowsSQL characterizes the existing commit and rollback publication owner.
func TestOperationMetadataCompletionFollowsSQL(t *testing.T) {
	for _, completion := range []string{"success", "rejected", "unknown", "rollback"} {
		t.Run(completion, func(t *testing.T) {
			fixture := newOperationFixture(t)
			kind := graph.StringKind("Private")
			fixture.sql.ExpectQuery(`(?s)with\s+existing as .*insert into kind`).
				WithArgs(pgx.NamedArgs{"name": kind.String()}).
				WillReturnRows(pgxmock.NewRows([]string{"id"}).AddRow(operationTestKindID + 1)).RowsWillBeClosed()
			_, err := fixture.tx.kindMapper.AssertKinds(context.Background(), graph.Kinds{kind})
			require.NoError(t, err)
			require.NotContains(t, fixture.tx.schemaManager.GetKindIDsByKind(), operationTestKindID+1)

			if completion != "rollback" {
				var commitErr error
				switch completion {
				case "rejected":
					commitErr = pgx.ErrTxCommitRollback
				case "unknown":
					commitErr = errors.New("connection lost during commit")
				}
				fixture.sql.ExpectCommit().WillReturnError(commitErr)
				require.ErrorIs(t, fixture.tx.Commit(), commitErr)
			}
			fixture.sql.ExpectRollback()
			fixture.tx.Close()
			require.Equal(t, completion == "success", fixture.tx.schemaManager.GetKindIDsByKind()[operationTestKindID+1] == kind)
		})
	}
}
