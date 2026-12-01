//go:build manual_integration

package integration

import (
	"encoding/json"
	"testing"

	"github.com/specterops/dawgs/graph"
	"github.com/specterops/dawgs/opengraph"
	"github.com/stretchr/testify/require"
)

// TestCorpusExactNumericAssertions covers distinctions a float64 round trip
// would lose, including properties and signed 64-bit boundaries.
func TestCorpusExactNumericAssertions(t *testing.T) {
	const large = int64(9007199254740993)
	expected := decodeAssertionValue[[]any](t, "scalar_values", json.RawMessage(`[9007199254740993, 9007199254740992, 1, 1.0, 1e0]`))
	require.Equal(t, scalarSignature(large), scalarSignature(expected[0]))
	require.NotEqual(t, scalarSignature(large), scalarSignature(expected[1]))
	require.NotEqual(t, scalarSignature(large), scalarSignature(float64(large)))
	for _, value := range expected[2:] {
		require.Equal(t, scalarSignature(int64(1)), scalarSignature(value))
	}
	require.Equal(t, scalarSignature(json.Number("9223372036854775808")), scalarSignature(float64(0x1p63)))
	_, integral := asInt64(float64(0x1p63))
	require.False(t, integral)

	var node nodeExpectation
	require.NoError(t, json.Unmarshal([]byte(`{"props":{"number":9007199254740993,"list":[1.0,9007199254740993]}}`), &node))
	properties := graph.NewProperties().Set("number", large).Set("list", []int64{1, large})
	require.True(t, propertiesMatch(properties, node.Props))
	require.Equal(t, propertyMapSignature(properties.Map), propertyMapSignature(node.Props))
	properties.Set("number", large-1)
	require.False(t, propertiesMatch(properties, node.Props))

	signature := func(value any) string {
		t.Helper()
		result := queryResult{rows: []resultRow{{values: []any{value}}}}
		return comparisonModeSignature(t, result, assertionContext{}, assertionScalarValues)
	}
	require.Equal(t, signature(large), signature(expected[0]))
	require.NotEqual(t, signature(large), signature(expected[1]))
}

// TestCypherTemplateDeclaredKinds preserves declared and fixture-derived schema kinds without adding entities.
func TestCypherTemplateDeclaredKinds(t *testing.T) {
	var file cypherTemplateFile
	require.NoError(t, json.Unmarshal([]byte(`{"node_kinds":["QueryOnly","Input"],"edge_kinds":["QueryLink"]}`), &file))

	fixture := &opengraph.Graph{
		Nodes: []opengraph.Node{{
			ID:    "a",
			Kinds: []string{"Input"},
		}},
		Edges: []opengraph.Edge{{
			StartID: "a",
			EndID:   "a",
			Kind:    "FixtureLink",
		}},
	}
	file.Families = []cypherTemplateFamily{{
		Fixture: fixture,
	}, {}}
	file.Metamorphic = []cypherMetamorphicFamily{{
		Fixture: fixture,
	}, {}}

	declaredKinds := cypherTemplateKinds([]cypherTemplateFile{file})
	require.ElementsMatch(t, []string{"QueryOnly", "Input"}, declaredKinds.nodes.Strings())
	require.ElementsMatch(t, []string{"QueryLink", "FixtureLink"}, declaredKinds.edges.Strings())
	require.Len(t, fixture.Nodes, 1, "schema declarations must not add fixture entities")
}
