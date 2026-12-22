package neo4j

import (
	"context"
	"testing"

	"github.com/specterops/dawgs/cypher/frontend"
	"github.com/stretchr/testify/require"
)

func TestCanTranslate(t *testing.T) {
	driver := &driver{}

	for _, testCase := range []struct {
		name             string
		query            string
		parameters       map[string]any
		wantQueryChanged bool
		wantQueryContent string
		wantParseError   bool
		wantError        string
	}{{
		name:  "query needs no rewrite",
		query: "MATCH (n) RETURN n",
	}, {
		name:  "query is rewritten",
		query: "MATCH (n:TemplateNodeKind1 $props) RETURN n",
		parameters: map[string]any{
			"props": map[string]any{"name": "beta"},
		},
		wantQueryChanged: true,
	}, {
		name:             "temporal comparison is rewritten",
		query:            "MATCH (n) WHERE n.lastseen >= datetime() RETURN n",
		wantQueryChanged: true,
		wantQueryContent: "datetime(n.lastseen)",
	}, {
		name:      "rewrite fails when pattern properties parameter is missing",
		query:     "MATCH (n:TemplateNodeKind1 $props) RETURN n",
		wantError: `pattern property parameter "props" was not provided`,
	}, {
		name:           "unparseable temporal candidate passes through",
		query:          "MATCH (n) WHERE n.lastseen >= datetime( RETURN n",
		wantParseError: true,
	}} {
		t.Run(testCase.name, func(t *testing.T) {
			if testCase.wantParseError {
				_, err := frontend.ParseCypher(frontend.NewContext(), testCase.query)
				require.Error(t, err)
			}

			err := driver.CanTranslate(context.Background(), testCase.query, testCase.parameters)
			if testCase.wantError != "" {
				require.ErrorContains(t, err, testCase.wantError)
			} else {
				require.NoError(t, err)
			}
		})
	}
}
