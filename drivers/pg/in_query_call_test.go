package pg

import (
	"context"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
)

// inQueryCallCases lists unsupported in-query procedure calls and their expected diagnostics.
func inQueryCallCases() []struct {
	// source is the query text supplied to the parser or rewriter.
	source string
	// message is the diagnostic substring expected for the rejected query.
	message string
} {
	var cases []struct {
		// source is the query text supplied to the parser or rewriter.
		source string
		// message is the diagnostic substring expected for the rejected query.
		message string
	}
	for _, invocation := range []string{"test.doNothing()", "test.write($value)", "db.labels() YIELD label AS name WHERE name = 'x'"} {
		for _, template := range []string{
			"CALL %s RETURN 1 AS x",
			"MATCH (n) CALL %s RETURN n",
			"WITH 1 AS x CALL %s RETURN x",
			"MATCH (n) CALL %s SET n.name = 'changed' RETURN n",
			"MATCH (n) CALL %s DETACH DELETE n",
			"MATCH (n) CALL %s CREATE (:PGV2IntegrationNode {name: 'rejected'})",
			"CREATE (:PGV2IntegrationNode {name: 'before'}) WITH 1 AS x CALL %s RETURN x",
			"MATCH (n) SET n.name = 'changed' WITH n CALL %s RETURN n",
			"MATCH (n) CALL %s WITH n RETURN n",
		} {
			cases = append(cases, struct {
				// source is the query text supplied to the parser or rewriter.
				source string
				// message is the diagnostic substring expected for the rejected query.
				message string
			}{
				source:  fmt.Sprintf(template, invocation),
				message: "in-query CALL is not supported",
			})
		}
	}
	return cases
}

// TestCompileTextRejectsInQueryCall checks that an embedded procedure call produces a compiler error.
func TestCompileTextRejectsInQueryCall(t *testing.T) {
	for _, optimized := range []bool{true, false} {
		t.Run(fmt.Sprint(optimized), func(t *testing.T) {
			setOptimizedTranslationForTest(t, optimized)
			manager := NewSchemaManagerWithOptions(nil, 0, DriverOptions{TranslationCacheEntries: 4})
			for _, tc := range inQueryCallCases() {
				t.Run(tc.source, func(t *testing.T) {
					for range 2 {
						compiled, err := manager.compileText(context.Background(), tc.source, map[string]any{"value": int64(1)}, 7)
						require.ErrorContains(t, err, tc.message)
						require.NotContains(t, err.Error(), "panic")
						require.Empty(t, compiled.Statement)
					}
				})
			}
		})
	}
}
