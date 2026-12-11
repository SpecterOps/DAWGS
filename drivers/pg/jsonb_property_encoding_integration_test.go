//go:build manual_integration

package pg

import (
	"context"
	"encoding/json"
	"math"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/specterops/dawgs/cypher/models/pgsql"
	"github.com/specterops/dawgs/graph"
	"github.com/stretchr/testify/require"
)

// compareJSONBEncodingsQuery reports whether two encodings are the same jsonb value, and returns the text PostgreSQL
// stores for each.
const compareJSONBEncodingsQuery = `
	SELECT $1::jsonb = $2::jsonb, $1::jsonb::text, $2::jsonb::text`

// TestPostgresJSONBPropertyEncodingMatchesEncodingJSON requires PostgreSQL to store the same jsonb value for property
// maps encoded by the driver as for the same maps encoded by encoding/json, which sorts object keys.
func TestPostgresJSONBPropertyEncodingMatchesEncodingJSON(t *testing.T) {
	var (
		ctx, cancel  = context.WithTimeout(context.Background(), 30*time.Second)
		propertyMaps = map[string]map[string]any{
			"html characters": {"html": "<script>a && b</script>", "<key>": "&"},
			"line separators": {"separators": "a\u2028b\u2029c"},
			"invalid utf8":    {"invalid": "a\xffb"},
			"control":         {"control": "\x01\x1f\t\n\r", "quotes": `"\`},
			"numbers":         {"min": int64(math.MinInt64), "max": int64(math.MaxInt64), "uint": uint64(math.MaxUint64), "tenth": 0.1, "large": 1e21, "small": 1e-7, "negative zero": math.Copysign(0, -1)},
			"nested":          {"outer": map[string]any{"b": 1, "a": map[string]any{"z": 1, "y": 2}}, "list": []any{map[string]any{"d": 1, "c": 2}, nil, "x"}},
			"slices":          {"strings": []string{"b", "a"}, "empty": []any{}, "nested nil": map[string]any{"names": []string(nil)}},
			"empty":           {},
		}
	)
	t.Cleanup(cancel)

	for _, fixture := range loadJSONBPropertyFixtures(t) {
		propertyMaps[fixture.name] = decodeJSONBPropertyMap(t, fixture.name, fixture.data)
	}

	config, err := pgx.ParseConfig(postgresIntegrationConnectionString(t))
	require.NoError(t, err)

	conn, err := pgx.ConnectConfig(ctx, config)
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, conn.Close(context.Background()))
	})

	for name, properties := range propertyMaps {
		t.Run(name, func(t *testing.T) {
			var (
				equal              bool
				expectedStoredText string
				actualStoredText   string
			)

			expected, err := json.Marshal(properties)
			require.NoError(t, err)

			actual, err := pgsql.PropertiesToJSONB(graph.AsProperties(properties))
			require.NoError(t, err)

			require.NoError(t, conn.QueryRow(ctx, compareJSONBEncodingsQuery, string(expected), actual).Scan(&equal, &expectedStoredText, &actualStoredText))
			require.True(t, equal, "expected %s, got %s", expected, actual.Bytes)
			require.Equal(t, expectedStoredText, actualStoredText)
		})
	}
}
