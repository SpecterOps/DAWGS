package translate

import (
	"context"
	"testing"

	"github.com/specterops/dawgs/cypher/frontend"
	"github.com/specterops/dawgs/graph"
	"github.com/stretchr/testify/require"
)

// TestParameterNamespaceKeepsVariablesIndependent pins caller parameters before,
// during and after graph/projection bindings of the same Cypher-visible symbol.
func TestParameterNamespaceKeepsVariablesIndependent(t *testing.T) {
	for _, test := range []struct {
		// source exercises one actual variable/parameter namespace collision.
		source string

		// symbol identifies the caller parameter whose binding must survive.
		symbol string
	}{
		{
			source: "MATCH (n:User {name:$n}) RETURN n",
			symbol: "n",
		},
		{
			source: "MATCH (entry:Computer)-[:HasSession]->(:User)-[:MemberOf*1..2]->(terminal:Group {name:$terminal}) RETURN id(entry) AS source, id(terminal) AS target",
			symbol: "terminal",
		},
		{
			source: "MATCH (n:User {name:$selected}) WITH n AS selected MATCH (other:User {name:$selected}) RETURN selected",
			symbol: "selected",
		},
		{
			source: "MATCH (n:User {name:$selected}) WITH n AS selected MATCH (other:User {name:$selected}) SET selected.flag=$selected RETURN selected",
			symbol: "selected",
		},
		{
			source: "MATCH (pi0:User {name:$pi0}) RETURN pi0",
			symbol: "pi0",
		},
		{
			source: "RETURN $p AS p, $p AS q",
			symbol: "p",
		},
	} {
		for _, mode := range []OptimizerMode{OptimizerEnabled, OptimizerDisabled} {
			t.Run(test.source+"/"+string(mode), func(t *testing.T) {
				query, err := frontend.ParseCypher(frontend.NewContext(), test.source)
				require.NoError(t, err)
				mapper := optimizerSafetyKindMapper()
				mapper.Put(graph.StringKind("HasSession"))
				translation, err := TranslateWithOptions(context.Background(), query, mapper,
					map[string]any{test.symbol: "chosen"}, DefaultGraphID, Options{
						OptimizerMode: mode,
					})
				require.NoError(t, err)
				require.Len(t, translation.ParameterSources, 1)
				for generated, original := range translation.ParameterSources {
					require.Equal(t, test.symbol, original)
					require.Equal(t, "chosen", translation.Parameters[generated])
				}

				formatted, err := Translated(translation)
				require.NoError(t, err)
				require.NotContains(t, formatted.Statement, "s0.pi0")
			})
		}
	}
}
