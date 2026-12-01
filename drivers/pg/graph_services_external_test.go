package pg_test

import (
	"context"
	"errors"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/specterops/dawgs/cypher/models/cypher"
	"github.com/specterops/dawgs/drivers/pg"
	"github.com/specterops/dawgs/drivers/pg/model"
	"github.com/specterops/dawgs/drivers/pg/pgutil"
	"github.com/specterops/dawgs/graph"
	"github.com/specterops/dawgs/query"
	"github.com/stretchr/testify/require"
)

// TestGraphTargetExternal preserves defaults, lazy assignment, failed lookup retry and reselection.
func TestGraphTargetExternal(t *testing.T) {
	var (
		target            pg.GraphTarget
		defaults, lookups int
		requested         []string

		defaultTarget = model.Graph{
			ID:   1,
			Name: "default",
		}
		cause   = errors.New("graph not found")
		missing = false
	)
	defaultGraph := func() (model.Graph, bool) {
		defaults++
		return defaultTarget, defaultTarget.ID != 0
	}
	lookup := func(schema graph.Graph) (model.Graph, error) {
		lookups++
		requested = append(requested, schema.Name)
		if missing {
			return model.Graph{}, cause
		}

		return model.Graph{
			ID:   2,
			Name: schema.Name,
		}, nil
	}
	resolved, err := target.Resolve(defaultGraph, lookup)
	require.NoError(t, err)
	require.Equal(t, defaultTarget, resolved)
	require.Zero(t, lookups)

	defaultTarget.ID = 0
	_, err = target.Resolve(defaultGraph, lookup)
	require.ErrorContains(t, err, "requires a graph target")

	target.Set(graph.Graph{
		Name: "unused",
	})
	target.Set(graph.Graph{})
	require.Zero(t, lookups)

	resolved, err = target.Resolve(defaultGraph, lookup)
	require.NoError(t, err)
	require.Empty(t, resolved.Name, "an explicit empty name is looked up, not defaulted")

	_, err = target.Resolve(defaultGraph, lookup)
	require.NoError(t, err)
	require.Equal(t, 1, lookups)

	target.Set(graph.Graph{
		Name: "retry",
	})
	missing = true
	_, err = target.Resolve(defaultGraph, lookup)
	require.ErrorIs(t, err, cause)

	missing = false
	resolved, err = target.Resolve(defaultGraph, lookup)
	require.NoError(t, err)
	require.Equal(t, "retry", resolved.Name)
	require.Equal(t, []string{"", "retry", "retry"}, requested)
	require.Equal(t, 2, defaults)
}

// TestGraphParseAndClassifiersExternal proves owned cached syntax without SQL or private contracts.
func TestGraphParseAndClassifiersExternal(t *testing.T) {
	manager := pg.NewSchemaManager(nil, 0)
	defer manager.Close()

	// parseScenario describes the expected mutation and staging classification.
	type parseScenario struct {
		// source supplies an actual parser input for routing classification.
		source string

		// mutation identifies syntax requiring caller mutation admission.
		mutation bool

		// staged identifies writes requiring sequential SQL command snapshots.
		staged bool
	}

	for _, scenario := range []parseScenario{
		{
			source: "MATCH (n) RETURN n",
		},
		{
			source:   "CREATE (n) RETURN n",
			mutation: true,
		},
		{
			source:   "CREATE (n) WITH n RETURN n",
			mutation: true,
			staged:   true,
		},
		{
			source:   "MATCH (n) WITH n SET n.x = 1 RETURN n",
			mutation: true,
		},
		{
			source:   "MATCH (n) SET n.x = 1 DELETE n",
			mutation: true,
			staged:   true,
		},
	} {
		syntax, err := manager.ParseQuery(scenario.source)
		require.NoError(t, err)
		require.Equal(t, scenario.mutation, pg.QueryMutates(syntax))
		require.Equal(t, scenario.staged, pg.QueryNeedsStages(syntax))

		syntax.SingleQuery = nil
		owned, err := manager.ParseQuery(scenario.source)
		require.NoError(t, err)
		require.NotNil(t, owned.SingleQuery, "mutating a routing AST cannot corrupt the cached parse")
	}
	require.False(t, pg.QueryMutates(nil))
	require.False(t, pg.QueryNeedsStages(&cypher.RegularQuery{}))

	_, err := manager.ParseQuery("MATCH (")
	require.Error(t, err)

	manager.Close()
	_, err = manager.ParseQuery("RETURN 1")
	require.NoError(t, err, "closing cache retention does not create an independent operation lifecycle")
}

// graphServiceResult observes shared builder cleanup without owning SQL.
type graphServiceResult struct {
	// Result supplies the unused graph methods for a no-row result.
	graph.Result

	// closed counts actual upstream releases.
	closed int

	// closeErr becomes visible only after resource release.
	closeErr error
}

// Close exposes a possible late error and records every upstream close.
func (s *graphServiceResult) Close() { s.closed++ }

// Error retains a failure first discovered during result drain.
func (s *graphServiceResult) Error() error {
	if s.closed > 0 {
		return s.closeErr
	}

	return nil
}

// TestSharedBuildersExternalUseInjectedAST proves both builders retain dispatch for reads and writes.
func TestSharedBuildersExternalUseInjectedAST(t *testing.T) {
	var queries []*cypher.RegularQuery
	execute := func(syntax *cypher.RegularQuery) graph.Result {
		queries = append(queries, syntax)
		return graph.NewErrorResult(nil)
	}
	var (
		nodes = pg.NewNodeQuery(context.Background(), execute)
		edges = pg.NewRelationshipQuery(context.Background(), execute)
	)
	require.Empty(t, queries, "constructing either builder is lazy")
	require.NoError(t, nodes.Filter(query.And()).Query(func(graph.Result) error { return nil }, query.Returning(query.Node())))
	require.NoError(t, pg.NewNodeQuery(context.Background(), execute).Update(graph.NewProperties().Set("updated", true).Delete("obsolete")))
	require.NoError(t, pg.NewNodeQuery(context.Background(), execute).Delete())
	require.NoError(t, edges.Filterf(func() graph.Criteria { return query.And() }).OrderBy(query.RelationshipID()).Offset(1).Limit(2).Query(func(graph.Result) error { return nil }, query.Returning(query.Relationship())))
	require.NoError(t, pg.NewRelationshipQuery(context.Background(), execute).Update(graph.NewProperties().Set("updated", true).Delete("obsolete")))
	require.NoError(t, pg.NewRelationshipQuery(context.Background(), execute).Delete())
	require.NoError(t, pg.NewRelationshipQuery(context.Background(), execute).Filter(query.Equals(query.StartID(), graph.ID(1))).FetchAllShortestPaths(func(cursor graph.Cursor[graph.Path]) error {
		for range cursor.Chan() {
			t.Error("empty source emitted a path")
		}

		return cursor.Error()
	}))
	require.Len(t, queries, 7)

	for index, syntax := range queries {
		require.Equal(t, index == 1 || index == 2 || index == 4 || index == 5, pg.QueryMutates(syntax))
	}
	prepared, err := pg.PrepareQueryAST(queries[6])
	require.NoError(t, err)
	require.Contains(t, prepared.Source(), "allShortestPaths")
}

// TestSharedBuilderCleanupExternal preserves delegate, late-close and panic cleanup semantics.
func TestSharedBuilderCleanupExternal(t *testing.T) {
	delegateErr, closeErr := errors.New("delegate failed"), errors.New("drain failed")
	for _, panicDelegate := range []bool{false, true} {
		result := &graphServiceResult{
			Result:   graph.NewErrorResult(nil),
			closeErr: closeErr,
		}
		builder := pg.NewNodeQuery(context.Background(), func(*cypher.RegularQuery) graph.Result { return result })
		if panicDelegate {
			require.Panics(t, func() {
				_ = builder.Query(func(graph.Result) error { panic(delegateErr) }, query.Returning(query.Node()))
			})
		} else {
			err := builder.Query(func(graph.Result) error { return delegateErr }, query.Returning(query.Node()))
			require.ErrorIs(t, err, delegateErr)
			require.ErrorIs(t, err, closeErr)
		}
		require.Equal(t, 1, result.closed)
	}
}

// graphServiceRows isolates row decoding and error retention from a SQL lifecycle.
type graphServiceRows struct {
	// Rows leaves unsupported pgx methods unused by the public graph decoder.
	pgx.Rows

	// fields supplies immutable names and JSON types for one row.
	fields []pgconn.FieldDescription

	// values contains scalar and graph-composite values for decoding.
	values []any

	// valuesErr models pgx decoding failure without a corresponding Err value.
	valuesErr error

	// closeErr becomes visible through Err after the stream closes.
	closeErr error

	// next counts calls so a single row is available before exhaustion.
	next int

	// closed counts releases of the borrowed row source.
	closed int
}

// Next emits one row and then exhausts.
func (s *graphServiceRows) Next() bool {
	s.next++
	return s.next == 1
}

// FieldDescriptions supplies the types needed by JSON decoding.
func (s *graphServiceRows) FieldDescriptions() []pgconn.FieldDescription { return s.fields }

// Values returns the caller-owned row or a simulated pgx decode failure.
func (s *graphServiceRows) Values() ([]any, error) { return s.values, s.valuesErr }

// Err exposes stream completion failures after Close.
func (s *graphServiceRows) Err() error {
	if s.closed > 0 {
		return s.closeErr
	}
	return nil
}

// Close records releases without closing a connection or transaction.
func (s *graphServiceRows) Close() { s.closed++ }

// TestGraphDecoderExternalUsesBorrowedRows proves memory-only composites, JSON and Values failure retention.
func TestGraphDecoderExternalUsesBorrowedRows(t *testing.T) {
	var (
		ctx    = context.Background()
		mapper = pgutil.NewInMemoryKindMapper()
		kind   = graph.StringKind("SharedKind")
		kindID = mapper.Put(kind)
	)
	rows := &graphServiceRows{
		fields: []pgconn.FieldDescription{{
			Name: "node",
		}, {
			Name:        "json",
			DataTypeOID: pgtype.JSONBOID,
		}},
		values: []any{map[string]any{"id": int64(9), "kind_ids": []int16{kindID}, "properties": map[string]any{"name": "decoded"}}, []byte(`{"count":7}`)},
	}
	result := pg.NewResult(ctx, rows, mapper)
	require.True(t, result.Next())
	require.Equal(t, []string{"node", "json"}, result.Keys())

	var node graph.Node
	require.True(t, result.Mapper().Map(result.Values()[0], &node))

	document := result.Values()[1].(map[string]any)
	require.Equal(t, graph.ID(9), node.ID)
	require.Equal(t, graph.Kinds{kind}, node.Kinds)
	require.Equal(t, "decoded", node.Properties.Map["name"])
	require.EqualValues(t, int64(7), document["count"])
	require.False(t, result.Next())
	require.NoError(t, result.Error())

	result.Close()
	require.Equal(t, 1, rows.closed)

	cause := errors.New("Values could not decode a field")
	failed := pg.NewResult(ctx, &graphServiceRows{
		valuesErr: cause,
	}, nil)
	require.False(t, failed.Next())
	require.ErrorIs(t, failed.Error(), cause)

	failed.Close()
	require.ErrorIs(t, failed.Error(), cause)
}

// TestTraversalSQLExternalRetainsCallerExecution checks open-request reset and session initialization.
func TestTraversalSQLExternalRetainsCallerExecution(t *testing.T) {
	ctx := context.Background()
	manager := pg.NewSchemaManager(nil, 0)
	defer manager.Close()

	var tokens []any
	execute := func(actual context.Context, statement string, arguments ...any) (pgconn.CommandTag, error) {
		require.Equal(t, ctx, actual)
		require.Contains(t, statement, "set_config('dawgs.traversal_token'")
		require.Len(t, arguments, 1)

		tokens = append(tokens, arguments[0])
		return pgconn.NewCommandTag("SELECT 1"), nil
	}
	for _, source := range []string{"RETURN 1", "MATCH p=(a)-[*1..2]->(b) RETURN p", "MATCH p=(a)-[*]->(b) RETURN p", "MATCH p=(a)-[*]->(b) RETURN p"} {
		syntax, err := manager.ParseQuery(source)
		require.NoError(t, err)
		require.NoError(t, pg.PrepareTraversalBudget(ctx, execute, syntax))
	}
	require.Len(t, tokens, 2)
	require.NotEqual(t, tokens[0], tokens[1])

	cause := errors.New("SQL initialization failed")
	failed := func(context.Context, string, ...any) (pgconn.CommandTag, error) { return pgconn.CommandTag{}, cause }
	syntax, err := manager.ParseQuery("MATCH p=(a)-[*]->(b) RETURN p")
	require.NoError(t, err)
	require.ErrorIs(t, pg.PrepareTraversalBudget(ctx, failed, syntax), cause)
}

// TestInsertHelpersReturnZeroOnDecodeFailure prevents invalid partial graph values from escaping.
func TestInsertHelpersReturnZeroOnDecodeFailure(t *testing.T) {
	for _, entity := range []string{"node", "relationship"} {
		t.Run(entity, func(t *testing.T) {
			var (
				ctx    = context.Background()
				mapper = pgutil.NewInMemoryKindMapper()
				rows   = &graphServiceRows{
					fields: []pgconn.FieldDescription{
						{
							Name: entity,
						},
					},
					values: []any{"invalid graph composite"},
				}
			)

			execute := func(string, map[string]any) graph.Result {
				return pg.NewResult(ctx, rows, mapper)
			}

			if entity == "node" {
				node, err := pg.InsertNode(ctx, metadataTestGraphID, mapper, execute, nil)
				require.Error(t, err)
				require.Nil(t, node)
			} else {
				edge, err := pg.InsertRelationship(ctx, metadataTestGraphID, mapper, execute, 1, 2, graph.StringKind("InvalidComposite"), nil)
				require.Error(t, err)
				require.Nil(t, edge)
			}

			require.Equal(t, 1, rows.closed, "decode failure must still close the borrowed result")
		})
	}
}

// TestInsertHelpersRequireSuccessfulCompletion checks that valid values still
// require a clean stream close before the entity is returned.
func TestInsertHelpersRequireSuccessfulCompletion(t *testing.T) {
	cause := errors.New("insert stream failed during close")
	for _, closeErr := range []error{nil, cause} {
		ctx := t.Context()
		mapper := pgutil.NewInMemoryKindMapper()
		kind := graph.StringKind("Inserted")
		kindID := mapper.Put(kind)
		nodeRows := &graphServiceRows{
			fields:   []pgconn.FieldDescription{{Name: "node"}},
			values:   []any{map[string]any{"id": int64(9), "kind_ids": []int16{kindID}, "properties": map[string]any{}}},
			closeErr: closeErr,
		}
		node, err := pg.InsertNode(ctx, metadataTestGraphID, mapper, func(string, map[string]any) graph.Result {
			return pg.NewResult(ctx, nodeRows, mapper)
		}, nil, kind)
		require.ErrorIs(t, err, closeErr)
		require.Equal(t, 1, nodeRows.closed)

		edgeRows := &graphServiceRows{
			fields: []pgconn.FieldDescription{{Name: "edge"}},
			values: []any{map[string]any{
				"id": int64(10), "start_id": int64(1), "end_id": int64(2), "kind_id": kindID, "properties": map[string]any{},
			}},
			closeErr: closeErr,
		}
		edge, err := pg.InsertRelationship(ctx, metadataTestGraphID, mapper, func(string, map[string]any) graph.Result {
			return pg.NewResult(ctx, edgeRows, mapper)
		}, 1, 2, kind, nil)
		require.ErrorIs(t, err, closeErr)
		require.Equal(t, 1, edgeRows.closed)
		if closeErr == nil {
			require.Equal(t, graph.ID(9), node.ID)
			require.Equal(t, graph.ID(10), edge.ID)
		} else {
			require.Nil(t, node)
			require.Nil(t, edge)
		}
	}
}
