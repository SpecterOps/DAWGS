package translate

import (
	"context"
	"testing"

	"github.com/specterops/dawgs/cypher/frontend"
	"github.com/specterops/dawgs/drivers/pg/pgutil"
	"github.com/stretchr/testify/require"
)

// TestPagingParameterTemplates checks paging bindings through RETURN and mutation-bearing WITH clauses.
func TestPagingParameterTemplates(t *testing.T) {
	for _, mode := range []OptimizerMode{OptimizerEnabled, OptimizerDisabled} {
		for _, source := range []string{
			`UNWIND [3,1,2] AS n RETURN n ORDER BY n SKIP $page_skip LIMIT $page_limit`,
			`UNWIND [3,1,2] AS n WITH n ORDER BY n SKIP $page_skip LIMIT $page_limit RETURN n`,
			`MATCH (n:NodeKind1) WITH n ORDER BY n.x SKIP $page_skip LIMIT $page_limit SET n.selected = true RETURN n`,
			`MATCH (n:NodeKind1) WITH n ORDER BY n.x SKIP $page_skip LIMIT $page_limit CREATE (:NodeKind2 {x:n.x})`,
		} {
			t.Run(string(mode)+"/"+source, func(t *testing.T) {
				parsed, err := frontend.ParseCypher(frontend.NewContext(), source)
				require.NoError(t, err)
				result, sources, err := TranslateWithOptionsAndParameterSources(context.Background(), parsed, optimizerSafetyKindMapper(), map[string]any{"page_skip": int64(1), "page_limit": int64(2)}, DefaultGraphID, Options{
					OptimizerMode: mode,
				})
				require.NoError(t, err)
				formatted, err := Translated(result)
				require.NoError(t, err)
				require.Contains(t, formatted.Statement, "offset @")
				require.Contains(t, formatted.Statement, "limit @")
				require.Equal(t, "page_skip", sources["pi0"])
				require.Equal(t, "page_limit", sources["pi1"])
			})
		}
	}
}

// TestPagingParameterRejectsInvalidValues exercises invalid types and values in both paging clauses.
func TestPagingParameterRejectsInvalidValues(t *testing.T) {
	for _, value := range []any{nil, -1, int64(-1), 1.5, "1", true} {
		for _, page := range []string{"SKIP", "LIMIT"} {
			parsed, err := frontend.ParseCypher(frontend.NewContext(), `RETURN 1 `+page+` $page`)
			require.NoError(t, err)
			_, err = Translate(context.Background(), parsed, pgutil.NewInMemoryKindMapper(), map[string]any{"page": value}, DefaultGraphID)
			require.ErrorContains(t, err, "must be a non-negative integer")
		}
	}
}
