package pg

import (
	"context"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/specterops/dawgs/graph"
	"github.com/stretchr/testify/require"
)

func TestAssertSchemaCancellationLeavesMetadataUnchanged(t *testing.T) {
	pool, err := NewPoolWithRuntimeConfig(context.Background(), testPoolConfig(t), RuntimeConfig{
		Pool: &PoolConfig{MinConnections: 0, MaxConnections: 1},
	})
	require.NoError(t, err)
	driver := NewDriver(0, pool)
	t.Cleanup(func() { require.NoError(t, driver.Close(context.Background())) })
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	definition := graph.Graph{Name: "cancelled_schema"}
	require.ErrorIs(t, driver.AssertSchema(ctx, graph.Schema{
		Graphs:       []graph.Graph{definition, {Name: "cancelled_secondary"}},
		DefaultGraph: definition,
	}), context.Canceled)
	require.Empty(t, driver.graphs)
	_, hasDefault := driver.DefaultGraph()
	require.False(t, hasDefault)
	require.Zero(t, pool.Stat().TotalConns(), "cancelled assertion must not connect to the database")
}

// TestBuildNodeDeleteStatement covers the statement/argument construction for DeleteNodesByKinds, including the guard
// that prevents an unresolved exclusion from widening the delete into an unguarded wipe.
func TestBuildNodeDeleteStatement(t *testing.T) {
	var (
		includeIDs = []int16{1, 2}
		excludeIDs = []int16{9}
	)

	t.Run("no filters deletes all nodes", func(t *testing.T) {
		statement, arguments := buildNodeDeleteStatement(false, nil, nil)
		require.Equal(t, "delete from node", statement)
		require.Empty(t, arguments)
	})

	t.Run("include only", func(t *testing.T) {
		statement, arguments := buildNodeDeleteStatement(true, includeIDs, nil)
		require.Equal(t, "delete from node where kind_ids operator (pg_catalog.&&) $1::int2[]", statement)
		require.Equal(t, []any{includeIDs}, arguments)
	})

	t.Run("exclude only", func(t *testing.T) {
		statement, arguments := buildNodeDeleteStatement(false, nil, excludeIDs)
		require.Equal(t, "delete from node where not (kind_ids operator (pg_catalog.&&) $1::int2[])", statement)
		require.Equal(t, []any{excludeIDs}, arguments)
	})

	t.Run("include and exclude are positionally numbered", func(t *testing.T) {
		statement, arguments := buildNodeDeleteStatement(true, includeIDs, excludeIDs)
		require.Equal(t, "delete from node where kind_ids operator (pg_catalog.&&) $1::int2[] and not (kind_ids operator (pg_catalog.&&) $2::int2[])", statement)
		require.Equal(t, []any{includeIDs, excludeIDs}, arguments)
	})

	t.Run("empty excludeIDs cannot widen the delete", func(t *testing.T) {
		// A requested-but-unresolved exclusion must never emit a not(... && '{}') clause that matches every row.
		statement, arguments := buildNodeDeleteStatement(false, nil, []int16{})
		require.Equal(t, "delete from node", statement)
		require.Empty(t, arguments)

		statement, arguments = buildNodeDeleteStatement(true, includeIDs, []int16{})
		require.Equal(t, "delete from node where kind_ids operator (pg_catalog.&&) $1::int2[]", statement)
		require.Equal(t, []any{includeIDs}, arguments)
	})

	t.Run("include requested with empty IDs is a tolerant no-op predicate", func(t *testing.T) {
		statement, arguments := buildNodeDeleteStatement(true, []int16{}, nil)
		require.Equal(t, "delete from node where kind_ids operator (pg_catalog.&&) $1::int2[]", statement)
		require.Equal(t, []any{[]int16{}}, arguments)
	})
}

// TestResolveKindIDsDefinedFastPath exercises the cache-hit path of resolveKindIDs, which resolves defined kinds
// without touching the database. The cache-miss/refresh and fail-closed exclude paths require a live pool and are
// covered by the integration suite.
func TestResolveKindIDsDefinedFastPath(t *testing.T) {
	ctx := context.Background()

	driver := &Driver{
		SchemaManager: NewSchemaManager(nil, 0),
	}

	var (
		userKind  = graph.StringKind("User")
		groupKind = graph.StringKind("Group")
	)
	driver.kindCache.merge(map[graph.Kind]int16{userKind: 1, groupKind: 2}, 0)

	t.Run("defined kinds resolve with no missing", func(t *testing.T) {
		ids, missing, err := driver.resolveKindIDs(ctx, graph.Kinds{userKind, groupKind})
		require.NoError(t, err)
		require.Empty(t, missing)
		require.ElementsMatch(t, []int16{1, 2}, ids)
	})

	t.Run("empty kinds short-circuit", func(t *testing.T) {
		ids, missing, err := driver.resolveKindIDs(ctx, nil)
		require.NoError(t, err)
		require.Nil(t, ids)
		require.Nil(t, missing)
	})
}

// TestDeleteRelationshipsByKindsEmptyIsNoop verifies that an empty kinds request returns before acquiring a
// connection, so it is a safe no-op rather than deleting every relationship.
func TestDeleteRelationshipsByKindsEmptyIsNoop(t *testing.T) {
	ctx := context.Background()

	driver := &Driver{SchemaManager: NewSchemaManager(nil, 0)}

	require.NoError(t, driver.DeleteRelationshipsByKinds(ctx, nil))
	require.NoError(t, driver.DeleteRelationshipsByKinds(ctx, graph.Kinds{}))
}

// TestOptionInitializeTraversalRuntimeAttestation verifies option initialize traversal runtime attestation behavior.
func TestOptionInitializeTraversalRuntimeAttestation(t *testing.T) {
	cfg, err := renderConfig(defaultBatchWriteSize, readOnlyTxOptions, []graph.TransactionOption{
		OptionInitializeTraversalRuntimeAttestation(),
	})
	require.NoError(t, err)
	require.True(t, cfg.initializeTraversalRuntimeAttestation)
}

// TestStableSnapshotIsolation verifies stable snapshot isolation behavior.
func TestStableSnapshotIsolation(t *testing.T) {
	require.False(t, stableSnapshotIsolation(""))
	require.False(t, stableSnapshotIsolation(pgx.ReadCommitted))
	require.True(t, stableSnapshotIsolation(pgx.RepeatableRead))
	require.True(t, stableSnapshotIsolation(pgx.Serializable))
}

// TestOptionSetStableSnapshotIsolationAllowsTemporaryWorkspaceWrites verifies option set stable snapshot isolation allows temporary workspace writes behavior.
func TestOptionSetStableSnapshotIsolationAllowsTemporaryWorkspaceWrites(t *testing.T) {
	for _, isolation := range []pgx.TxIsoLevel{pgx.RepeatableRead, pgx.Serializable} {
		cfg, err := renderConfig(defaultBatchWriteSize, readOnlyTxOptions, []graph.TransactionOption{
			OptionSetTransactionIsolation(isolation),
		})
		require.NoError(t, err)
		require.Equal(t, isolation, cfg.Options.IsoLevel)
		require.Equal(t, pgx.ReadWrite, cfg.Options.AccessMode)
	}
}

func TestCanTranslate(t *testing.T) {
	manager := NewSchemaManagerWithOptions(nil, 0, DriverOptions{
		TranslationCacheEntries: 4,
	})

	// Translation requires either an instantiated pool to check for kinds/handle unknown kinds,
	// or kinds to exist in the cache
	require.True(t, manager.kindCache.merge(map[graph.Kind]int16{
		graph.StringKind("User"):   1,
		graph.StringKind("KNOWS"):  2,
		graph.StringKind("Person"): 3,
	}, manager.kindCache.current.Load().epoch))

	driver := &Driver{
		SchemaManager: manager,
	}

	for _, tc := range []struct {
		name      string
		query     string
		wantError string
	}{
		{
			name:  "supported query",
			query: "MATCH (n) RETURN n",
		},
		{
			name:  "translation passes case which would fail execution for type mismatch",
			query: "MATCH (n:User) WHERE n.name = 123 RETURN n",
		},
		{
			name:  "translation passes case which would fail execution for math error",
			query: "RETURN 7 / 0",
		},
		{
			name:      "translation rejects MERGE without PostgreSQL lowering",
			query:     "MATCH (n) MERGE (n)-[:KNOWS]->(:Person)",
			wantError: "unable to translate cypher type: *cypher.Merge",
		},
		{
			name:      "frontend rejects standalone CALL",
			query:     "CALL db.labels()",
			wantError: "standalone CALL is not supported",
		},
		{
			name:      "frontend rejects in-query CALL",
			query:     "MATCH (n) CALL db.labels() YIELD label RETURN label",
			wantError: "in-query CALL is not supported",
		},
		{
			name:      "frontend rejects CREATE UNIQUE",
			query:     "CREATE UNIQUE (n:User)",
			wantError: "CREATE UNIQUE is not supported",
		},
		{
			name:      "frontend rejects shortest-path expressions",
			query:     "RETURN shortestPath((a)-[:R*]->(b)) AS p",
			wantError: "shortest-path expressions are not supported",
		},
		{
			name:      "frontend rejects list indexing",
			query:     "WITH [1,2] AS xs RETURN xs[0]",
			wantError: "list indexing is not supported",
		},
		{
			name:      "translation rejects quantifiers in projections",
			query:     "RETURN all(x IN [1] WHERE x = 1) AS value",
			wantError: "aggregate grouping expression has unsupported type pgsql.Select",
		},
		{
			name:      "translation rejects unsupported temporal component access",
			query:     "RETURN date('2020-01-01').year AS v",
			wantError: "unsupported temporal type component year on cast type date",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := driver.CanTranslate(context.Background(), tc.query, nil)
			if tc.wantError != "" {
				require.Error(t, err)
				require.NotContains(t, err.Error(), "cypher translation panicked")
				require.ErrorContains(t, err, tc.wantError)
			} else {
				require.NoError(t, err)
			}
		})
	}
}
