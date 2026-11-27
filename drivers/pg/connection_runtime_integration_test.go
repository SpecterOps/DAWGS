//go:build manual_integration

package pg

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/specterops/dawgs/cypher/models/pgsql/optimize"
	"github.com/specterops/dawgs/cypher/models/pgsql/translate"
	"github.com/specterops/dawgs/graph"
	"github.com/stretchr/testify/require"
)

var (
	// v2IntegrationGraphName names the graph every V2 runtime integration
	// fixture writes to.
	v2IntegrationGraphName = "pg_v2_integration"

	// clearV2IntegrationEdgesQuery removes the V2 integration graph's edges
	// through the graph-name lookup so fixture cleanup needs no graph ID.
	clearV2IntegrationEdgesQuery = "delete from edge where graph_id = (select id from graph where name = '" + v2IntegrationGraphName + "')"
)

var (
	// v2IntegrationNodeKind identifies the node kind seeded by V2 integration fixtures.
	v2IntegrationNodeKind = graph.StringKind("PGV2IntegrationNode")

	// v2IntegrationEdgeKind identifies the relationship kind seeded by V2 integration fixtures.
	v2IntegrationEdgeKind = graph.StringKind("PGV2IntegrationEdge")

	// v2IntegrationSchema declares the single-graph schema every V2 integration fixture asserts.
	v2IntegrationSchema = graph.Schema{
		Graphs: []graph.Graph{{
			Name:  v2IntegrationGraphName,
			Nodes: graph.Kinds{v2IntegrationNodeKind},
			Edges: graph.Kinds{v2IntegrationEdgeKind},
		}},
		DefaultGraph: graph.Graph{
			Name: v2IntegrationGraphName,
		},
	}
)

// v2IntegrationFixture holds the endpoints of the single edge seeded for a test.
type v2IntegrationFixture struct {
	// start is the source node ID of the seeded relationship.
	start graph.ID

	// end is the target node ID of the seeded relationship.
	end graph.ID
}

// postgresV2IntegrationConnectionString returns the PostgreSQL CONNECTION_STRING,
// skipping the test when it is unset or not a PostgreSQL URL.
func postgresV2IntegrationConnectionString(t *testing.T) string {
	t.Helper()
	connectionString := os.Getenv("CONNECTION_STRING")
	if connectionString == "" {
		t.Skip("CONNECTION_STRING env var is not set")
	}
	normalized := strings.ToLower(connectionString)
	if !strings.HasPrefix(normalized, "postgres://") && !strings.HasPrefix(normalized, "postgresql://") {
		t.Skip("CONNECTION_STRING is not a PostgreSQL connection string")
	}
	return connectionString
}

// newV2IntegrationDriver creates a deterministic test pool after exercising
// the same production hook composition used by NewPool. Production continues
// to mirror v1's fixed pool sizing; this test helper uses a bounded pool only
// to prove physical-connection lifecycle behavior.
func newV2IntegrationDriver(t *testing.T, maxConns int32, capacity int, afterRelease func(*pgx.Conn) bool) *Driver {
	t.Helper()
	ctx := context.Background()
	poolConfig, err := pgxpool.ParseConfig(postgresV2IntegrationConnectionString(t))
	require.NoError(t, err)
	poolConfig.MinConns = 0
	poolConfig.MaxConns = maxConns
	poolConfig.AfterRelease = afterRelease

	config := RuntimeConfig{
		TranslationCacheEntries: capacity,
		Pool:                    &PoolConfig{MinConnections: 0, MaxConnections: maxConns},
	}
	pool, err := NewPoolWithRuntimeConfig(ctx, poolConfig, config)
	require.NoError(t, err)
	driver := NewDriver(0, pool)
	t.Cleanup(func() {
		require.NoError(t, driver.Close(context.Background()))
	})
	return driver
}

// requireEventually polls condition until it holds or a two-second deadline
// expires, failing the test with description.
func requireEventually(t *testing.T, condition func() bool, description string) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if condition() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", description)
}

// setUpV2IntegrationGraph asserts the V2 schema, clears stale rows, seeds one
// relationship between two nodes, and registers cleanup of the seeded rows.
func setUpV2IntegrationGraph(t *testing.T, driver *Driver) v2IntegrationFixture {
	t.Helper()
	ctx := context.Background()
	require.NoError(t, driver.AssertSchema(ctx, v2IntegrationSchema))
	t.Cleanup(func() {
		_ = driver.WriteTransaction(context.Background(), func(tx graph.Transaction) error {
			if err := deleteV2IntegrationRelationships(tx); err != nil {
				return err
			}
			return tx.Nodes().Delete()
		})
	})
	require.NoError(t, driver.WriteTransaction(ctx, func(tx graph.Transaction) error {
		if err := deleteV2IntegrationRelationships(tx); err != nil {
			return err
		}
		return tx.Nodes().Delete()
	}))

	fixture := v2IntegrationFixture{}
	require.NoError(t, driver.WriteTransaction(ctx, func(tx graph.Transaction) error {
		start, err := tx.CreateNode(graph.NewProperties().Set("name", "start"), v2IntegrationNodeKind)
		if err != nil {
			return err
		}
		end, err := tx.CreateNode(graph.NewProperties().Set("name", "end"), v2IntegrationNodeKind)
		if err != nil {
			return err
		}
		if _, err := tx.CreateRelationshipByIDs(start.ID, end.ID, v2IntegrationEdgeKind, graph.NewProperties().Set("name", "edge")); err != nil {
			return err
		}
		fixture.start = start.ID
		fixture.end = end.ID
		return nil
	}))
	return fixture
}

// deleteV2IntegrationRelationships removes every edge of the fixture graph
// through the raw graph-name cleanup query.
func deleteV2IntegrationRelationships(tx graph.Transaction) error {
	result := tx.Raw(clearV2IntegrationEdgesQuery, nil)
	defer result.Close()
	for result.Next() {
	}
	return result.Error()
}

// TestV2RefreshTraversalTopologySynopsisTracksGraphMutation verifies that a
// synopsis refresh after a write advances epochs and node counts.
func TestV2RefreshTraversalTopologySynopsisTracksGraphMutation(t *testing.T) {
	driver := newV2IntegrationDriver(t, 1, 4, nil)
	setUpV2IntegrationGraph(t, driver)
	ctx := context.Background()

	initial, err := driver.RefreshTraversalTopologySynopsis(ctx, v2IntegrationSchema.DefaultGraph)
	require.NoError(t, err)
	require.True(t, initial.Available())
	require.Equal(t, "topology-fixed-suffix-counts-v1", initial.EstimatorVersion)
	require.GreaterOrEqual(t, initial.NodeCount, int64(2))
	require.GreaterOrEqual(t, initial.EdgeCount, int64(1))

	require.NoError(t, driver.WriteTransaction(ctx, func(tx graph.Transaction) error {
		_, err := tx.CreateNode(graph.NewProperties().Set("name", "after-synopsis"), v2IntegrationNodeKind)
		return err
	}))

	refreshed, err := driver.RefreshTraversalTopologySynopsis(ctx, v2IntegrationSchema.DefaultGraph)
	require.NoError(t, err)
	require.True(t, refreshed.Available())
	require.Greater(t, refreshed.Epoch, initial.Epoch)
	require.Greater(t, refreshed.SourceMutationEpoch, initial.SourceMutationEpoch)
	require.GreaterOrEqual(t, refreshed.NodeCount, initial.NodeCount+1)
}

// structuralASPV3Policy builds a structurally authorized ASP v3 traversal
// policy whose allowlist covers the given evidence query.
func structuralASPV3Policy(t *testing.T, evidenceQuery string) TraversalPolicy {
	t.Helper()
	shape := TraversalShape{
		Version:               TraversalShapeVersion,
		Family:                "ASP",
		Direction:             "outbound",
		ObservationMode:       "all_paths",
		MinimumDepth:          1,
		MaximumDepth:          4,
		RelationshipKindCount: 1,
	}
	shape.Fingerprint = TraversalShapeFingerprint(shape)
	candidate := string(optimize.ShortestPathExecutorASPI1DAG)
	selector := "v2-structural-asp-v1"
	template := TraversalSQLTemplateSHA256(candidate, selector, "guarded_dual_arm", shape)
	digest := TraversalPolicyQuerySHA256(evidenceQuery)
	evidence := map[string]map[string]string{}
	for _, role := range []string{"aa", "confirmation", "performance", "resource", "reference_closure", "operational"} {
		evidence[role] = map[string]string{"path": role + ".json", "sha256": strings.Repeat("0", sha256.Size*2)}
	}
	raw, err := json.Marshal(map[string]any{
		"version": 3, "candidate": candidate, "selector_version": selector,
		"source_commit": "v2-integration", "source_sha256": strings.Repeat("0", sha256.Size*2),
		"binary_sha256": strings.Repeat("1", sha256.Size*2), "corpus_sha256": strings.Repeat("2", sha256.Size*2),
		"operational_candidate_sql_sha256": strings.Repeat("3", sha256.Size*2),
		"execution_boundary":               "guarded_dual_arm", "fallback_executor": string(optimize.ShortestPathExecutorASPA1DAG),
		"caps": map[string]int64{"state_limit": 1000, "predecessor_limit": 1000, "enumeration_limit": 1000, "output_bytes_limit": 1 << 20},
		"buckets": []map[string]any{{
			"name": "v2-structural-asp", "query_sha256": []string{digest}, "qualification_split": []string{"training", "holdout"},
			"direction": shape.Direction, "observation_mode": shape.ObservationMode, "minimum_depth": shape.MinimumDepth, "maximum_depth": shape.MaximumDepth,
			"relationship_kind_count": shape.RelationshipKindCount, "untyped_relationship": shape.UntypedRelationship,
			"structural_shape_version": shape.Version, "structural_family": shape.Family, "structural_shape_sha256": shape.Fingerprint, "sql_template_sha256": template,
		}},
		"evidence": evidence,
	})
	require.NoError(t, err)
	sum := sha256.Sum256(raw)
	return TraversalPolicy{
		Generation:              1,
		PromotionManifestSHA256: hex.EncodeToString(sum[:]),
		PromotionManifestJSON:   raw,
		QuerySHA256Allowlist:    []string{digest},
		ShortestPathExecutor:    optimize.ShortestPathExecutorASPI1DAG,
	}
}

// TestV2StructuralTraversalPolicyExecutesVerifiedEquivalentShape verifies a
// structurally authorized ASP policy serves an equivalent-shape query.
func TestV2StructuralTraversalPolicyExecutesVerifiedEquivalentShape(t *testing.T) {
	driver := newV2IntegrationDriver(t, 1, 4, nil)
	fixture := setUpV2IntegrationGraph(t, driver)
	evidenceQuery := "MATCH p = allShortestPaths((s)-[:PGV2IntegrationEdge*1..4]->(e)) WHERE id(s) = $start AND id(e) = $end RETURN p"
	require.NoError(t, driver.SetTraversalPolicy(structuralASPV3Policy(t, evidenceQuery)))
	structurallyEquivalent := "MATCH route = allShortestPaths((left)-[:PGV2IntegrationEdge*1..4]->(right)) WHERE id(left) = $source AND id(right) = $target RETURN route"

	ctx := context.Background()
	require.NoError(t, driver.ReadTransaction(ctx, func(tx graph.Transaction) error {
		result := tx.Query(structurallyEquivalent, map[string]any{"source": fixture.start, "target": fixture.end})
		defer result.Close()
		for result.Next() {
		}
		return result.Error()
	}, OptionSetTransactionIsolation(pgx.RepeatableRead)))
	stats := driver.TranslationCacheStats()
	require.Equal(t, uint64(1), stats.StrategySelection.StructuralAuthorized)
}

// TestV2TopologyRouteDecisionShadowsOnlyWithinStableSnapshot verifies route
// decisions shadow the incumbent only inside one stable snapshot.
func TestV2TopologyRouteDecisionShadowsOnlyWithinStableSnapshot(t *testing.T) {
	driver := newV2IntegrationDriver(t, 1, 4, nil)
	setUpV2IntegrationGraph(t, driver)
	ctx := context.Background()
	_, err := driver.RefreshTraversalTopologySynopsis(ctx, v2IntegrationSchema.DefaultGraph)
	require.NoError(t, err)
	query := `
MATCH (root:PGV2IntegrationNode)
WHERE root.name = 'start'
MATCH path = (root)-[:PGV2IntegrationEdge*0..16]->(:PGV2IntegrationNode)-[:PGV2IntegrationEdge]->(:PGV2IntegrationNode)-[:PGV2IntegrationEdge]->(:PGV2IntegrationNode)-[:PGV2IntegrationEdge]->(:PGV2IntegrationNode)
RETURN path`

	require.NoError(t, driver.ReadTransaction(ctx, func(tx graph.Transaction) error {
		for range 2 {
			result := tx.Query(query, nil)
			for result.Next() {
			}
			result.Close()
			if err := result.Error(); err != nil {
				return err
			}
		}
		return nil
	}, OptionSetTransactionIsolation(pgx.RepeatableRead)))
	stats := driver.TranslationCacheStats().TraversalRouteDecision
	require.Equal(t, uint64(1), stats.ShadowMiss)
	require.Equal(t, uint64(1), stats.ShadowHit)
}

// v2TopologyFixedSuffixPolicy builds a topology-selected fixed-suffix policy
// whose allowlist covers the given evidence query and shape.
func v2TopologyFixedSuffixPolicy(t *testing.T, evidenceQuery string, shape TraversalShape) TraversalPolicy {
	t.Helper()
	digest := TraversalPolicyQuerySHA256(evidenceQuery)
	candidate := string(optimize.ExpansionSearchPolicyTopologyFixedSuffixV1)
	evidence := map[string]map[string]string{}
	for _, role := range []string{"aa", "confirmation", "performance", "resource", "reference_closure", "operational"} {
		evidence[role] = map[string]string{"path": role + ".json", "sha256": strings.Repeat("0", sha256.Size*2)}
	}
	bucket := map[string]any{
		"name": "v2-topology-fixed-suffix", "query_sha256": []string{digest}, "qualification_split": []string{"training", "holdout"},
		"direction": shape.Direction, "observation_mode": shape.ObservationMode, "minimum_depth": shape.MinimumDepth, "maximum_depth": shape.MaximumDepth,
		"suffix_length": shape.SuffixLength, "candidate_strategy": shape.CandidateStrategy,
		"structural_shape_version": shape.Version, "structural_family": shape.Family, "structural_shape_sha256": shape.Fingerprint,
		"sql_template_sha256": TraversalSQLTemplateSHA256(candidate, candidate, "transaction_retry", shape),
	}
	raw, err := json.Marshal(map[string]any{
		"version": 4, "candidate": candidate, "selector_version": candidate, "execution_boundary": "transaction_retry", "fallback_executor": string(optimize.ExpansionSearchStepwiseForward),
		"source_commit": "v2-integration", "source_sha256": strings.Repeat("1", sha256.Size*2), "binary_sha256": strings.Repeat("2", sha256.Size*2), "corpus_sha256": strings.Repeat("3", sha256.Size*2),
		"operational_candidate_sql_sha256": strings.Repeat("4", sha256.Size*2),
		"topology_estimator_version":       "topology-fixed-suffix-counts-v1", "synopsis_schema_version": "topology-synopsis-schema-v2", "route_cache_protocol": "topology-selected-routing-v1",
		"topology_thresholds": map[string]int64{"maximum_edge_to_node_ratio_per_mille": 1000},
		"caps": map[string]int64{
			"suffix_row_limit": optimize.ExpansionSearchSuffixReverseGuardSuffixRowLimit, "state_limit": optimize.ExpansionSearchSuffixReverseGuardStateLimit,
			"output_row_limit": optimize.ExpansionSearchSuffixReverseRetryOutputRowLimit, "output_bytes_limit": optimize.ExpansionSearchSuffixReverseRetryOutputBytesLimit,
		},
		"buckets": []map[string]any{bucket}, "evidence": evidence,
	})
	require.NoError(t, err)
	sum := sha256.Sum256(raw)
	return TraversalPolicy{
		Generation:                1,
		PromotionManifestSHA256:   hex.EncodeToString(sum[:]),
		PromotionManifestJSON:     raw,
		QuerySHA256Allowlist:      []string{digest},
		EnableTopologyFixedSuffix: true,
	}
}

// TestV2TopologyFixedSuffixExecutesOnlyAfterSnapshotRouteCacheHit verifies the
// fixed-suffix candidate executes only after a snapshot route-cache hit.
func TestV2TopologyFixedSuffixExecutesOnlyAfterSnapshotRouteCacheHit(t *testing.T) {
	driver := newV2IntegrationDriver(t, 1, 8, nil)
	setUpV2IntegrationGraph(t, driver)
	ctx := context.Background()
	_, err := driver.RefreshTraversalTopologySynopsis(ctx, v2IntegrationSchema.DefaultGraph)
	require.NoError(t, err)
	query := `
MATCH (root:PGV2IntegrationNode)
WHERE root.name = 'start'
MATCH path = (root)-[:PGV2IntegrationEdge*0..16]->(:PGV2IntegrationNode)-[:PGV2IntegrationEdge]->(:PGV2IntegrationNode)-[:PGV2IntegrationEdge]->(:PGV2IntegrationNode)-[:PGV2IntegrationEdge]->(:PGV2IntegrationNode)
RETURN path`
	shape := TraversalShape{
		Version:           TraversalFixedSuffixShapeVersion,
		Family:            "fixed_suffix_expansion",
		Direction:         "outbound",
		ObservationMode:   "full_path",
		MinimumDepth:      0,
		MaximumDepth:      16,
		SuffixLength:      3,
		CandidateStrategy: string(optimize.ExpansionSearchSuffixSeededReverse),
	}
	shape.Fingerprint = TraversalShapeFingerprint(shape)
	require.Equal(t, TraversalFixedSuffixShapeVersion, shape.Version)
	require.NoError(t, driver.SetTraversalPolicy(v2TopologyFixedSuffixPolicy(t, query, shape)))

	require.NoError(t, driver.ReadTransaction(ctx, func(tx graph.Transaction) error {
		for range 2 {
			result := tx.Query(query, nil)
			for result.Next() {
			}
			result.Close()
			if err := result.Error(); err != nil {
				return err
			}
		}
		return nil
	}, OptionSetTransactionIsolation(pgx.RepeatableRead)))
	stats := driver.TranslationCacheStats()
	require.Equal(t, uint64(1), stats.TraversalRouteDecision.ShadowMiss)
	require.Equal(t, uint64(1), stats.TraversalRouteDecision.CandidateHit)
	require.Equal(t, uint64(1), stats.StrategySelection.TopologySelected)
}

// TestV2TopologyFixedSuffixKeepsCorrelatedPredicatesOnIncumbent verifies that
// even an allowlisted manifest cannot enroll a correlated suffix outside the
// compiler's exact reverse envelope, so both policy versions keep the incumbent.
func TestV2TopologyFixedSuffixKeepsCorrelatedPredicatesOnIncumbent(t *testing.T) {
	for _, firstUse := range []bool{false, true} {
		t.Run(fmt.Sprint(firstUse), func(t *testing.T) {
			driver := newV2IntegrationDriver(t, 1, 8, nil)
			fixture := setUpV2IntegrationGraph(t, driver)
			ctx := context.Background()
			require.NoError(t, driver.WriteTransaction(ctx, func(tx graph.Transaction) error {
				middle, err := tx.CreateNode(graph.NewProperties().Set("name", "middle"), v2IntegrationNodeKind)
				if err != nil {
					return err
				}
				terminal, err := tx.CreateNode(graph.NewProperties().Set("name", "wrong"), v2IntegrationNodeKind)
				if err != nil {
					return err
				}
				if _, err := tx.CreateRelationshipByIDs(fixture.end, middle.ID, v2IntegrationEdgeKind, graph.NewProperties()); err != nil {
					return err
				}
				_, err = tx.CreateRelationshipByIDs(middle.ID, terminal.ID, v2IntegrationEdgeKind, graph.NewProperties())
				return err
			}))
			_, err := driver.RefreshTraversalTopologySynopsis(ctx, v2IntegrationSchema.DefaultGraph)
			require.NoError(t, err)
			query := `MATCH (root:PGV2IntegrationNode) WHERE root.name = 'start'
WITH root, $wanted AS wanted
MATCH path = (root)-[:PGV2IntegrationEdge*0..16]->()-[:PGV2IntegrationEdge]->(:PGV2IntegrationNode)-[:PGV2IntegrationEdge]->(:PGV2IntegrationNode)-[:PGV2IntegrationEdge]->(terminal:PGV2IntegrationNode)
WHERE terminal.name = wanted RETURN path`
			shape := TraversalShape{Version: TraversalFixedSuffixShapeVersion, Family: "fixed_suffix_expansion", Direction: "outbound", ObservationMode: "full_path", MinimumDepth: 0, MaximumDepth: 16, SuffixLength: 3, CandidateStrategy: string(optimize.ExpansionSearchSuffixSeededReverse)}
			shape.Fingerprint = TraversalShapeFingerprint(shape)
			policy := v2TopologyFixedSuffixPolicy(t, query, shape)
			if firstUse {
				policy.EnableTopologyFixedSuffix = false
				policy.EnableTopologyFixedSuffixFirstUse = true
				var manifest map[string]any
				require.NoError(t, json.Unmarshal(policy.PromotionManifestJSON, &manifest))
				candidate := string(optimize.ExpansionSearchPolicyTopologyFixedSuffixFirstUseV1)
				manifest["version"], manifest["candidate"], manifest["selector_version"] = 5, candidate, candidate
				manifest["execution_boundary"] = "first_use_transaction_retry"
				manifest["route_cache_protocol"] = "topology-selected-first-use-routing-v1"
				for _, value := range manifest["buckets"].([]any) {
					value.(map[string]any)["sql_template_sha256"] = TraversalSQLTemplateSHA256(candidate, candidate, "first_use_transaction_retry", shape)
				}
				policy.PromotionManifestJSON, err = json.Marshal(manifest)
				require.NoError(t, err)
				sum := sha256.Sum256(policy.PromotionManifestJSON)
				policy.PromotionManifestSHA256 = hex.EncodeToString(sum[:])
			}
			require.NoError(t, driver.SetTraversalPolicy(policy))
			require.NoError(t, driver.ReadTransaction(ctx, func(tx graph.Transaction) error {
				for _, wanted := range []string{"wanted", "wrong"} {
					for range 2 {
						result := tx.Query(query, map[string]any{"wanted": wanted})
						count := 0
						for result.Next() {
							var path graph.Path
							require.NoError(t, result.Scan(&path))
							require.Len(t, path.Edges, 3)
							count++
						}
						result.Close()
						require.NoError(t, result.Error())
						if wanted == "wanted" {
							require.Zero(t, count)
						} else {
							require.Equal(t, 1, count)
						}
					}
				}
				return nil
			}, OptionSetTransactionIsolation(pgx.RepeatableRead)))
			stats := driver.TranslationCacheStats()
			require.Zero(t, stats.TraversalRouteDecision.CandidateHit)
			require.Zero(t, stats.StrategySelection.TopologySelected)
		})
	}
}

// TestV2TopologyFixedSuffixFirstUseExecutesWithinStableSnapshot verifies the
// first-use fixed-suffix candidate executes within one stable snapshot.
func TestV2TopologyFixedSuffixFirstUseExecutesWithinStableSnapshot(t *testing.T) {
	driver := newV2IntegrationDriver(t, 1, 8, nil)
	setUpV2IntegrationGraph(t, driver)
	ctx := context.Background()
	_, err := driver.RefreshTraversalTopologySynopsis(ctx, v2IntegrationSchema.DefaultGraph)
	require.NoError(t, err)
	query := `MATCH (root:PGV2IntegrationNode) WHERE root.name = 'start' MATCH path = (root)-[:PGV2IntegrationEdge*0..16]->(:PGV2IntegrationNode)-[:PGV2IntegrationEdge]->(:PGV2IntegrationNode)-[:PGV2IntegrationEdge]->(:PGV2IntegrationNode)-[:PGV2IntegrationEdge]->(:PGV2IntegrationNode) RETURN path`
	shape := TraversalShape{Version: TraversalFixedSuffixShapeVersion, Family: "fixed_suffix_expansion", Direction: "outbound", ObservationMode: "full_path", MinimumDepth: 0, MaximumDepth: 16, SuffixLength: 3, CandidateStrategy: string(optimize.ExpansionSearchSuffixSeededReverse)}
	shape.Fingerprint = TraversalShapeFingerprint(shape)
	policy := v2TopologyFixedSuffixPolicy(t, query, shape)
	policy.EnableTopologyFixedSuffix = false
	policy.EnableTopologyFixedSuffixFirstUse = true
	var manifest map[string]any
	require.NoError(t, json.Unmarshal(policy.PromotionManifestJSON, &manifest))
	firstUse := string(optimize.ExpansionSearchPolicyTopologyFixedSuffixFirstUseV1)
	manifest["version"], manifest["candidate"], manifest["selector_version"] = 5, firstUse, firstUse
	manifest["execution_boundary"], manifest["route_cache_protocol"] = "first_use_transaction_retry", "topology-selected-first-use-routing-v1"
	bucket := manifest["buckets"].([]any)[0].(map[string]any)
	bucket["sql_template_sha256"] = TraversalSQLTemplateSHA256(firstUse, firstUse, "first_use_transaction_retry", shape)
	raw, err := json.Marshal(manifest)
	require.NoError(t, err)
	sum := sha256.Sum256(raw)
	policy.PromotionManifestJSON, policy.PromotionManifestSHA256 = raw, hex.EncodeToString(sum[:])
	require.NoError(t, driver.SetTraversalPolicy(policy))

	require.NoError(t, driver.ReadTransaction(ctx, func(tx graph.Transaction) error {
		result := tx.Query(query, nil)
		for result.Next() {
		}
		result.Close()
		return result.Error()
	}, OptionSetTransactionIsolation(pgx.RepeatableRead)))
	stats := driver.TranslationCacheStats()
	require.Equal(t, uint64(1), stats.TraversalRouteDecision.FirstUseCandidate)
	require.Equal(t, uint64(1), stats.StrategySelection.TopologySelected)
}

// snapshotQuery executes query on database and returns every result row.
func snapshotQuery(ctx context.Context, database graph.Database, query string, parameters map[string]any) ([][]any, error) {
	var rows [][]any
	err := database.ReadTransaction(ctx, func(tx graph.Transaction) error {
		result := tx.Query(query, parameters)
		defer result.Close()
		for result.Next() {
			rows = append(rows, append([]any(nil), result.Values()...))
		}
		return result.Error()
	})
	return rows, err
}

// rawExecutionError runs a guaranteed divide-by-zero raw statement and returns
// its execution error.
func rawExecutionError(ctx context.Context, database graph.Database) error {
	return database.ReadTransaction(ctx, func(tx graph.Transaction) error {
		result := tx.Raw("select 1 / 0", nil)
		defer result.Close()
		for result.Next() {
		}
		return result.Error()
	})
}

// v2ScalarQuery returns the node-count query used to warm and compare caches.
func v2ScalarQuery() string {
	return "MATCH (n:PGV2IntegrationNode) RETURN count(n)"
}

// TestV2NewPoolConstructsAnExplicitOptInDriver verifies an explicitly
// constructed pool applies the configured cache capacity and pool bounds.
func TestV2NewPoolConstructsAnExplicitOptInDriver(t *testing.T) {
	poolConfig, err := pgxpool.ParseConfig(postgresV2IntegrationConnectionString(t))
	require.NoError(t, err)
	pool, err := NewPoolWithRuntimeConfig(context.Background(), poolConfig, RuntimeConfig{
		TranslationCacheEntries: 2,
		Pool:                    &PoolConfig{MinConnections: 0, MaxConnections: 1},
	})
	require.NoError(t, err)
	driver := NewDriver(0, pool)
	t.Cleanup(func() {
		require.NoError(t, driver.Close(context.Background()))
	})
	setUpV2IntegrationGraph(t, driver)

	_, err = snapshotQuery(context.Background(), driver, v2ScalarQuery(), nil)
	require.NoError(t, err)
	stats := driver.TranslationCacheStats()
	require.Equal(t, 2, stats.CapacityPerConnection)
	require.Equal(t, int32(0), stats.MinConnections)
	require.Equal(t, int32(1), stats.MaxConnections)
	require.NotEmpty(t, stats.Connections)
}

// TestV2TranslationCacheSurvivesLeaseReleaseAndReacquisition verifies a
// connection keeps its translation cache across release and reacquisition.
func TestV2TranslationCacheSurvivesLeaseReleaseAndReacquisition(t *testing.T) {
	driver := newV2IntegrationDriver(t, 1, 4, nil)
	setUpV2IntegrationGraph(t, driver)

	_, err := snapshotQuery(context.Background(), driver, v2ScalarQuery(), nil)
	require.NoError(t, err)
	first := driver.TranslationCacheStats()
	require.Len(t, first.Connections, 1)
	require.Equal(t, uint64(1), first.Aggregate.Misses)
	connectionID := first.Connections[0].ID

	_, err = snapshotQuery(context.Background(), driver, v2ScalarQuery(), nil)
	require.NoError(t, err)
	second := driver.TranslationCacheStats()
	require.Len(t, second.Connections, 1)
	require.Equal(t, connectionID, second.Connections[0].ID)
	require.Equal(t, uint64(1), second.Aggregate.Hits)
}

// TestV2StableSnapshotTraversalWorkspaceReadiness verifies that the v2
// provider avoids redundant setup only for the same live connection and
// schema generation.
func TestV2StableSnapshotTraversalWorkspaceReadiness(t *testing.T) {
	driver := newV2IntegrationDriver(t, 1, 4, nil)
	setUpV2IntegrationGraph(t, driver)
	ctx := context.Background()
	stableSnapshot := func() error {
		return driver.ReadTransaction(ctx, func(tx graph.Transaction) error {
			result := tx.Query("MATCH p = shortestPath((s)-[*1..]->(e)) RETURN p", nil)
			defer result.Close()
			return result.Error()
		}, OptionSetTransactionIsolation(pgx.RepeatableRead))
	}

	require.NoError(t, stableSnapshot())
	require.NoError(t, stableSnapshot())
	stats := driver.TranslationCacheStats()
	require.Equal(t, uint64(1), stats.TraversalWorkspace.Initializations)
	require.Equal(t, uint64(1), stats.TraversalWorkspace.Reuses)
	require.True(t, stats.Connections[0].TraversalWorkspace.Ready)

	require.NoError(t, driver.RefreshKinds(ctx))
	stats = driver.TranslationCacheStats()
	require.False(t, stats.Connections[0].TraversalWorkspace.Ready)
	require.NoError(t, stableSnapshot())
	stats = driver.TranslationCacheStats()
	require.Equal(t, uint64(2), stats.TraversalWorkspace.Initializations)
}

// TestV2TraversalWorkspaceReadinessAlsoWarmsReadCommitted verifies the V2
// physical-connection workspace can serve ordinary one-statement traversal
// reads. The workspace is session-local only, so this does not widen the
// stable-snapshot requirement for manifest-selected candidates.
func TestV2TraversalWorkspaceReadinessAlsoWarmsReadCommitted(t *testing.T) {
	driver := newV2IntegrationDriver(t, 1, 4, nil)
	setUpV2IntegrationGraph(t, driver)
	ctx := context.Background()
	run := func() error {
		return driver.ReadTransaction(ctx, func(tx graph.Transaction) error {
			result := tx.Query("MATCH p = shortestPath((s)-[*1..]->(e)) RETURN p", nil)
			defer result.Close()
			return result.Error()
		})
	}

	require.NoError(t, run())
	require.NoError(t, run())
	stats := driver.TranslationCacheStats()
	require.Equal(t, uint64(1), stats.TraversalWorkspace.Initializations)
	require.Equal(t, uint64(1), stats.TraversalWorkspace.Reuses)
	require.True(t, stats.Connections[0].TraversalWorkspace.Ready)
}

// TestV2StatementWarmupUsesPooledPGXCacheNames verifies that an opt-in warmup
// creates one server statement per physical connection and leaves only a
// query-text-free identity in V2 lifecycle state.
func TestV2StatementWarmupUsesPooledPGXCacheNames(t *testing.T) {
	driver := newV2IntegrationDriver(t, 1, 4, nil)
	setUpV2IntegrationGraph(t, driver)
	ctx := context.Background()
	require.NoError(t, driver.WarmStatements(ctx, "select 1", "select 1"))

	connection, err := driver.pool.Acquire(ctx)
	require.NoError(t, err)
	identity := sha256.Sum256([]byte("select 1"))
	var prepared int
	require.NoError(t, connection.QueryRow(ctx, "select count(*) from pg_prepared_statements where name = $1", pgxStatementCacheName(identity)).Scan(&prepared))
	require.Equal(t, 1, prepared)
	var value int
	require.NoError(t, connection.QueryRow(ctx, "select 1", pgx.QueryExecModeCacheStatement).Scan(&value))
	require.Equal(t, 1, value)

	stats := driver.TranslationCacheStats()
	require.Equal(t, uint64(1), stats.PreparedStatements.Prepared)
	require.Equal(t, 1, stats.PreparedStatements.Entries)

	connection.Release()
	driver.pool.Reset()
	requireEventually(t, func() bool {
		stats := driver.TranslationCacheStats()
		return stats.LiveConnections == 0 && stats.PreparedStatements.Entries == 0
	}, "prepared statement retirement")
}

// TestV2StatementWarmupPolicyAppliesToNewConnections verifies the warmup policy
// prepares the statement on connections created after the policy was set.
func TestV2StatementWarmupPolicyAppliesToNewConnections(t *testing.T) {
	driver := newV2IntegrationDriver(t, 1, 1, nil)
	ctx := context.Background()
	require.NoError(t, driver.SetStatementWarmupPolicy(ctx, "select 1"))
	driver.pool.Reset()
	requireEventually(t, func() bool { return driver.TranslationCacheStats().LiveConnections == 0 }, "warm connection retirement")
	connection, err := driver.pool.Acquire(ctx)
	require.NoError(t, err)
	defer connection.Release()
	identity := sha256.Sum256([]byte("select 1"))
	var prepared int
	require.NoError(t, connection.QueryRow(ctx, "select count(*) from pg_prepared_statements where name = $1", pgxStatementCacheName(identity)).Scan(&prepared))
	require.Equal(t, 1, prepared)
}

// TestV2PhysicalConnectionsHaveIndependentCaches verifies two physical
// connections hold separate translation cache instances.
func TestV2PhysicalConnectionsHaveIndependentCaches(t *testing.T) {
	driver := newV2IntegrationDriver(t, 2, 2, nil)
	ctx := context.Background()
	first, err := driver.pool.Acquire(ctx)
	require.NoError(t, err)
	defer first.Release()
	second, err := driver.pool.Acquire(ctx)
	require.NoError(t, err)
	defer second.Release()
	require.NotSame(t, first.Conn(), second.Conn())

	firstCache, ok := driver.runtime.provider.CacheForConnection(first.Conn()).(*connectionTranslationCache)
	require.True(t, ok)
	secondCache, ok := driver.runtime.provider.CacheForConnection(second.Conn()).(*connectionTranslationCache)
	require.True(t, ok)
	_, _, err = firstCache.TranslateWithPolicy("RETURN 1", 1, nil, "integration", func() (translate.Result, string, error) {
		return translate.Result{Parameters: map[string]any{}, ParameterSources: map[string]string{}}, "select 1", nil
	})
	require.NoError(t, err)
	require.Equal(t, 1, firstCache.statsSnapshot().Entries)
	require.Zero(t, secondCache.statsSnapshot().Entries)
}

// TestV2ConnectionCloseAndRejectedReleaseDestroyCaches verifies pool reset and
// rejected releases destroy per-connection translation caches.
func TestV2ConnectionCloseAndRejectedReleaseDestroyCaches(t *testing.T) {
	t.Run("pool reset retires state and replacement starts empty", func(t *testing.T) {
		driver := newV2IntegrationDriver(t, 1, 2, nil)
		setUpV2IntegrationGraph(t, driver)
		_, err := snapshotQuery(context.Background(), driver, v2ScalarQuery(), nil)
		require.NoError(t, err)
		before := driver.TranslationCacheStats()
		require.Len(t, before.Connections, 1)
		oldID := before.Connections[0].ID

		driver.pool.Reset()
		requireEventually(t, func() bool {
			stats := driver.TranslationCacheStats()
			return stats.LiveConnections == 0 && stats.RetiredConnections >= 1
		}, "physical connection cache retirement")

		_, err = snapshotQuery(context.Background(), driver, v2ScalarQuery(), nil)
		require.NoError(t, err)
		after := driver.TranslationCacheStats()
		require.Len(t, after.Connections, 1)
		require.NotEqual(t, oldID, after.Connections[0].ID)
		require.GreaterOrEqual(t, after.Aggregate.Misses, uint64(2))
	})

	t.Run("rejected release closes registered cache", func(t *testing.T) {
		driver := newV2IntegrationDriver(t, 1, 2, func(*pgx.Conn) bool { return false })
		setUpV2IntegrationGraph(t, driver)
		conn, err := driver.pool.Acquire(context.Background())
		require.NoError(t, err)
		physical := conn.Conn()
		cache, ok := driver.runtime.provider.CacheForConnection(physical).(*connectionTranslationCache)
		require.True(t, ok)
		_, _, err = cache.TranslateWithPolicy("RETURN 1", 1, nil, "integration", func() (translate.Result, string, error) {
			return translate.Result{Parameters: map[string]any{}, ParameterSources: map[string]string{}}, "select 1", nil
		})
		require.NoError(t, err)
		conn.Release()
		requireEventually(t, func() bool {
			return driver.runtime.provider.CacheForConnection(physical) == nil
		}, "rejected-release cache cleanup")
	})
}

// TestV2SchemaGenerationAndCapacityPreventStaleTranslationReuse verifies a kind
// refresh bumps the schema generation and the capacity bound evicts stale
// translations instead of reusing them.
func TestV2SchemaGenerationAndCapacityPreventStaleTranslationReuse(t *testing.T) {
	driver := newV2IntegrationDriver(t, 1, 1, nil)
	fixture := setUpV2IntegrationGraph(t, driver)
	ctx := context.Background()
	_, err := snapshotQuery(ctx, driver, v2ScalarQuery(), nil)
	require.NoError(t, err)
	before := driver.TranslationCacheStats()
	require.Len(t, before.Connections, 1)
	connectionID := before.Connections[0].ID
	generation := before.SchemaGeneration

	require.NoError(t, driver.RefreshKinds(ctx))
	_, err = snapshotQuery(ctx, driver, v2ScalarQuery(), nil)
	require.NoError(t, err)
	afterGeneration := driver.TranslationCacheStats()
	require.Equal(t, connectionID, afterGeneration.Connections[0].ID)
	require.Greater(t, afterGeneration.SchemaGeneration, generation)
	require.GreaterOrEqual(t, afterGeneration.Aggregate.Misses, uint64(2))

	_, err = snapshotQuery(ctx, driver, "MATCH (n:PGV2IntegrationNode) WHERE id(n) = $id RETURN n", map[string]any{"id": fixture.start})
	require.NoError(t, err)
	stats := driver.TranslationCacheStats()
	require.LessOrEqual(t, stats.Connections[0].Translation.Entries, 1)
	require.Equal(t, 1, stats.CapacityPerConnection)
}

// TestFinalizedDriverPreservesCoreResultsAndFailureBoundaries verifies a
// finalized driver produces results identical to a default driver, including
// translation errors, raw execution errors, rollback boundaries, cancellation,
// and post-failure reads.
func TestFinalizedDriverPreservesCoreResultsAndFailureBoundaries(t *testing.T) {
	configuredDriver := newV2IntegrationDriver(t, 1, 4, nil)
	fixture := setUpV2IntegrationGraph(t, configuredDriver)
	poolConfig, err := pgxpool.ParseConfig(postgresV2IntegrationConnectionString(t))
	require.NoError(t, err)
	pool, err := NewPool(poolConfig)
	require.NoError(t, err)
	defaultDriver := NewDriver(0, pool)
	t.Cleanup(func() { require.NoError(t, defaultDriver.Close(context.Background())) })
	require.NoError(t, defaultDriver.AssertSchema(context.Background(), v2IntegrationSchema))

	for _, testCase := range []struct {
		name       string
		query      string
		parameters map[string]any
	}{
		{"scalar", v2ScalarQuery(), nil},
		{"node", "MATCH (n:PGV2IntegrationNode) WHERE id(n) = $id RETURN n", map[string]any{"id": fixture.start}},
		{"relationship", "MATCH ()-[r:PGV2IntegrationEdge]->() RETURN r", nil},
		{"path", "MATCH p = (a:PGV2IntegrationNode)-[:PGV2IntegrationEdge]->(b:PGV2IntegrationNode) WHERE id(a) = $start_id AND id(b) = $end_id RETURN p", map[string]any{"start_id": fixture.start, "end_id": fixture.end}},
		{"no rows", "MATCH (n:PGV2IntegrationNode) WHERE id(n) = $id RETURN n", map[string]any{"id": graph.ID(0)}},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			configuredRows, configuredErr := snapshotQuery(context.Background(), configuredDriver, testCase.query, testCase.parameters)
			defaultRows, defaultErr := snapshotQuery(context.Background(), defaultDriver, testCase.query, testCase.parameters)
			require.NoError(t, configuredErr)
			require.NoError(t, defaultErr)
			require.True(t, reflect.DeepEqual(configuredRows, defaultRows), "configured rows %v differ from default rows %v", configuredRows, defaultRows)
		})
	}

	_, configuredTranslationErr := snapshotQuery(context.Background(), configuredDriver, "MATCH (", nil)
	_, defaultTranslationErr := snapshotQuery(context.Background(), defaultDriver, "MATCH (", nil)
	require.Error(t, configuredTranslationErr)
	require.Error(t, defaultTranslationErr)
	require.Error(t, rawExecutionError(context.Background(), configuredDriver))
	require.Error(t, rawExecutionError(context.Background(), defaultDriver))

	rollback := errors.New("force rollback")
	for _, database := range []graph.Database{configuredDriver, defaultDriver} {
		err := database.WriteTransaction(context.Background(), func(tx graph.Transaction) error {
			if _, err := tx.CreateNode(graph.NewProperties(), v2IntegrationNodeKind); err != nil {
				return err
			}
			return rollback
		})
		require.ErrorIs(t, err, rollback)
		rows, err := snapshotQuery(context.Background(), database, v2ScalarQuery(), nil)
		require.NoError(t, err)
		require.Equal(t, [][]any{{int64(2)}}, rows)
	}

	cancelCtx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()
	cancelErr := configuredDriver.ReadTransaction(cancelCtx, func(tx graph.Transaction) error {
		result := tx.Raw("select pg_sleep(1)", nil)
		defer result.Close()
		for result.Next() {
		}
		return result.Error()
	})
	require.Error(t, cancelErr)
	rows, err := snapshotQuery(context.Background(), configuredDriver, v2ScalarQuery(), nil)
	require.NoError(t, err)
	require.Equal(t, [][]any{{int64(2)}}, rows)
}
