package pg

import (
	"testing"

	"github.com/specterops/dawgs/cypher/models/pgsql"
	"github.com/specterops/dawgs/graph"
	"github.com/stretchr/testify/require"
)

// jsonbPropertySet is a group of property maps that BenchmarkJSONBPropertyEncoding encodes together in each op.
type jsonbPropertySet struct {
	// name identifies the set's node or edge shape in benchmark output.
	name string

	// properties are encoded in order once per op.
	properties []*graph.Properties
}

// decodeJSONBPropertyMap decodes a jsonb document into the property map the driver encodes when it writes a node or
// edge. It uses the driver's own decoder, so integers are int64 values as they are when properties are read, changed
// and written back.
func decodeJSONBPropertyMap(tb testing.TB, name string, document []byte) map[string]any {
	tb.Helper()

	var properties map[string]any

	require.NoError(tb, unmarshalJSONNumbers(document, &properties), name)
	return properties
}

// TestJSONBPropertyFixturesEncode checks that every property fixture survives a round trip through the driver: encoded
// for a node or edge write, then decoded as the driver reads it, it gives back the same property map.
func TestJSONBPropertyFixturesEncode(t *testing.T) {
	for _, fixture := range loadJSONBPropertyFixtures(t) {
		t.Run(fixture.name, func(t *testing.T) {
			var (
				properties = decodeJSONBPropertyMap(t, fixture.name, fixture.data)
				decoded    map[string]any
			)

			encoded, err := pgsql.PropertiesToJSONB(graph.AsProperties(properties))
			require.NoError(t, err)
			require.NoError(t, unmarshalJSONNumbers(encoded.Bytes, &decoded))
			require.Equal(t, properties, decoded)
		})
	}
}

// BenchmarkJSONBPropertyEncoding measures how the PostgreSQL driver encodes node and edge property maps for jsonb
// parameters when it writes them. Each fixture is decoded into a property map first, and only the encoding is timed.
// The all case encodes every fixture per op. Set DAWGS_JSONB_SAMPLES to a file of jsonb documents, one per line, to
// add a samples case.
func BenchmarkJSONBPropertyEncoding(b *testing.B) {
	var (
		fixtures = loadJSONBPropertyFixtures(b)
		samples  = loadJSONBPropertySamples(b)
		sets     = make([]jsonbPropertySet, 0, len(fixtures)+2)
		allSet   = jsonbPropertySet{
			name: "all",
		}
	)

	for _, fixture := range fixtures {
		properties := graph.AsProperties(decodeJSONBPropertyMap(b, fixture.name, fixture.data))

		sets = append(sets, jsonbPropertySet{
			name:       fixture.name,
			properties: []*graph.Properties{properties},
		})
		allSet.properties = append(allSet.properties, properties)
	}

	sets = append(sets, allSet)

	if samples != nil {
		sampleSet := jsonbPropertySet{
			name:       "samples",
			properties: make([]*graph.Properties, 0, len(samples)),
		}

		for _, sample := range samples {
			sampleSet.properties = append(sampleSet.properties, graph.AsProperties(decodeJSONBPropertyMap(b, sampleSet.name, sample)))
		}

		sets = append(sets, sampleSet)
	}

	for _, set := range sets {
		var encodedBytes int64

		for _, properties := range set.properties {
			encoded, err := pgsql.PropertiesToJSONB(properties)
			require.NoError(b, err)
			encodedBytes += int64(len(encoded.Bytes))
		}

		b.Run(set.name, func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(encodedBytes)
			for b.Loop() {
				for _, properties := range set.properties {
					if _, err := pgsql.PropertiesToJSONB(properties); err != nil {
						b.Fatal(err)
					}
				}
			}
		})
	}
}
