package pg

import (
	"encoding/json"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgtype"
	"github.com/stretchr/testify/require"
)

func TestJSONCodecsPreserveNumbers(t *testing.T) {
	typeMap := pgtype.NewMap()
	installJSONCodecs(typeMap)
	for _, oid := range []uint32{pgtype.JSONOID, pgtype.JSONBOID} {
		for _, format := range []int16{pgtype.TextFormatCode, pgtype.BinaryFormatCode} {
			for _, test := range []struct {
				source string
				want   any
			}{
				{"42", int64(42)},
				{"4611686018427387905", int64(4611686018427387905)},
				{"9007199254740993", int64(9007199254740993)},
				{"-9007199254740993", int64(-9007199254740993)},
				{"9223372036854775807", int64(math.MaxInt64)},
				{"-9223372036854775808", int64(math.MinInt64)},
				{"1.0", float64(1)}, {"1e3", float64(1000)}, {"1.25", 1.25},
				{`{"nested":[4611686018427387905,{"min":-9223372036854775808}],"text":"9007199254740993"}`, map[string]any{"nested": []any{int64(4611686018427387905), map[string]any{"min": int64(math.MinInt64)}}, "text": "9007199254740993"}},
				{"null", nil}, {"true", true}, {`"alpha"`, "alpha"},
				{"[]", []any{}}, {"{}", map[string]any{}},
			} {
				encoded, err := typeMap.Encode(oid, format, json.RawMessage(test.source), nil)
				require.NoError(t, err)
				dataType := requirePGType(t, typeMap, oid)
				decoded, err := dataType.Codec.DecodeValue(typeMap, oid, format, encoded)
				require.NoError(t, err, test.source)
				require.Equal(t, test.want, decoded, "oid=%d format=%d %s", oid, format, test.source)
				var scanned any
				require.NoError(t, typeMap.Scan(oid, format, encoded, &scanned))
				require.Equal(t, test.want, scanned)
			}
			for _, source := range []string{"9223372036854775808", "-9223372036854775809", "1e309", `{"nested":[9223372036854775808]}`} {
				encoded, err := typeMap.Encode(oid, format, json.RawMessage(source), nil)
				require.NoError(t, err)
				_, err = requirePGType(t, typeMap, oid).Codec.DecodeValue(typeMap, oid, format, encoded)
				require.ErrorContains(t, err, "range")
			}
		}
	}
}

func TestJSONCodecsArrayElements(t *testing.T) {
	typeMap := pgtype.NewMap()
	installJSONCodecs(typeMap)
	for _, oid := range []uint32{pgtype.JSONArrayOID, pgtype.JSONBArrayOID} {
		for _, format := range []int16{pgtype.TextFormatCode, pgtype.BinaryFormatCode} {
			encoded, err := typeMap.Encode(oid, format, []json.RawMessage{json.RawMessage("4611686018427387905"), nil, json.RawMessage(`{"n":9223372036854775807}`)}, nil)
			require.NoError(t, err)
			decoded, err := requirePGType(t, typeMap, oid).Codec.DecodeValue(typeMap, oid, format, encoded)
			require.NoError(t, err)
			require.Equal(t, []any{int64(4611686018427387905), nil, map[string]any{"n": int64(math.MaxInt64)}}, decoded)
		}
	}
}

func TestUnmarshalJSONNumbersTargetsAndErrors(t *testing.T) {
	var properties map[string]any
	require.NoError(t, unmarshalJSONNumbers([]byte(`{"n":4611686018427387905}`), &properties))
	require.Equal(t, int64(4611686018427387905), properties["n"])
	var list []any
	require.NoError(t, unmarshalJSONNumbers([]byte(`[4611686018427387905]`), &list))
	require.Equal(t, []any{int64(4611686018427387905)}, list)
	var typed struct {
		N int64 `json:"n"`
	}
	require.NoError(t, unmarshalJSONNumbers([]byte(`{"n":4611686018427387905}`), &typed))
	require.Equal(t, int64(4611686018427387905), typed.N)
	for _, source := range []string{"", "{", "42 true", "42 trailing"} {
		var value any
		require.Error(t, unmarshalJSONNumbers([]byte(source), &value))
	}
	require.ErrorContains(t, unmarshalJSONNumbers([]byte(`{"n":9223372036854775808}`), &properties), `property "n"`)
	require.ErrorContains(t, unmarshalJSONNumbers([]byte(`[1e309]`), &list), "index 0")
}

func TestDecodeJSONValueExactInteger(t *testing.T) {
	value, ok := decodeJSONValue([]byte("4611686018427387905"))
	require.True(t, ok)
	require.Equal(t, int64(4611686018427387905), value)
}

// BenchmarkJSONNumberDecoding compares decoding strategies while preserving exact JSON number representations.
func BenchmarkJSONNumberDecoding(b *testing.B) {
	for _, source := range []struct {
		// name identifies this test case in subtest and benchmark output.
		name string
		// json is the JSON document supplied to the decoder.
		json string
	}{
		{
			name: "scalar",
			json: "4611686018427387905",
		},
		{
			name: "properties",
			json: `{"large":4611686018427387905,"name":"node","values":[1,2,3],"fraction":1.25}`,
		},
	} {
		for _, decoder := range []struct {
			// name identifies the decoding strategy in benchmark output.
			name string
			// unmarshal decodes the representative payload with the selected number policy.
			unmarshal func([]byte, any) error
		}{
			{
				name:      "float64_reference",
				unmarshal: json.Unmarshal,
			}, {
				name:      "exact_numbers",
				unmarshal: unmarshalJSONNumbers,
			},
		} {
			b.Run(source.name+"/"+decoder.name, func(b *testing.B) {
				data := []byte(source.json)
				b.ReportAllocs()
				for b.Loop() {
					var value any
					if err := decoder.unmarshal(data, &value); err != nil {
						b.Fatal(err)
					}
				}
			})
		}
	}
}

const (
	// jsonbPropertyFixturesPath names the file of jsonb property fixtures, relative to the package directory.
	jsonbPropertyFixturesPath = "testdata/jsonb_properties.txt"

	// jsonbSamplesPathEnv names the environment variable that points the property benchmarks at a file of jsonb
	// documents, one per line, taken from a real graph.
	jsonbSamplesPathEnv = "DAWGS_JSONB_SAMPLES"
)

// jsonbPropertyDocument is one jsonb document used to benchmark property decoding.
type jsonbPropertyDocument struct {
	// name identifies the document's node or edge shape in benchmark output.
	name string

	// data is the document as PostgreSQL returns jsonb text.
	data []byte
}

// jsonbDocumentSet is a group of jsonb documents that BenchmarkJSONBPropertyDecoding decodes together in each op.
type jsonbDocumentSet struct {
	// name identifies the document set in benchmark output.
	name string

	// documents are decoded in order once per op.
	documents [][]byte
}

// loadJSONBPropertyFixtures reads testdata/jsonb_properties.txt. Each line holds a name and a jsonb document
// separated by a tab. The documents have the keys, value types and string lengths of BloodHound node and edge
// property maps, with synthetic values, rendered as PostgreSQL returns jsonb text: keys ordered by length then
// bytes, ": " and ", " separators, and numbers in plain decimal notation.
func loadJSONBPropertyFixtures(tb testing.TB) []jsonbPropertyDocument {
	tb.Helper()

	var documents []jsonbPropertyDocument

	content, err := os.ReadFile(filepath.FromSlash(jsonbPropertyFixturesPath))
	require.NoError(tb, err)

	for _, line := range strings.Split(string(content), "\n") {
		// A checkout with CRLF line endings leaves a carriage return on each line.
		if line = strings.TrimSuffix(line, "\r"); line == "" {
			continue
		}

		name, data, found := strings.Cut(line, "\t")
		require.True(tb, found, "fixture line without a tab: %q", line)

		documents = append(documents, jsonbPropertyDocument{
			name: name,
			data: []byte(data),
		})
	}

	return documents
}

// loadJSONBPropertySamples reads the file named by DAWGS_JSONB_SAMPLES, one jsonb document per line, or returns
// nil when it is unset. See docs/testing.md for producing the file from a database.
func loadJSONBPropertySamples(tb testing.TB) [][]byte {
	tb.Helper()

	var (
		samplesPath = os.Getenv(jsonbSamplesPathEnv)
		samples     [][]byte
	)

	if samplesPath == "" {
		return nil
	}

	content, err := os.ReadFile(samplesPath)
	require.NoError(tb, err)

	for _, line := range strings.Split(string(content), "\n") {
		if line = strings.TrimSpace(line); line != "" {
			samples = append(samples, []byte(line))
		}
	}

	require.NotEmpty(tb, samples, "%s file %s has no documents", jsonbSamplesPathEnv, samplesPath)
	return samples
}

// TestJSONBPropertyFixturesDecode checks that every property fixture has a unique name and decodes to a non-empty
// property map whose numbers are exact int64 values, so the decoding benchmarks measure realistic documents.
func TestJSONBPropertyFixturesDecode(t *testing.T) {
	var (
		documents = loadJSONBPropertyFixtures(t)
		integers  int
		decimals  int
		seenNames = map[string]struct{}{}
	)

	require.NotEmpty(t, documents)

	for _, document := range documents {
		var properties map[string]any

		require.NoError(t, unmarshalJSONNumbers(document.data, &properties), document.name)
		require.NotEmpty(t, properties, document.name)

		if _, duplicate := seenNames[document.name]; duplicate {
			t.Fatalf("duplicate fixture name %s", document.name)
		}

		seenNames[document.name] = struct{}{}

		for _, value := range properties {
			switch value.(type) {
			case int64:
				integers++
			case float64:
				decimals++
			case json.Number:
				t.Fatalf("%s: json.Number left in decoded properties", document.name)
			}
		}
	}

	// The fixtures must exercise exact integers, which PostgreSQL property maps carry for timestamps and flags.
	require.Positive(t, integers)
	require.Zero(t, decimals, "update this assertion if fixtures gain fractional numbers")
}

// BenchmarkJSONBPropertyDecoding decodes property maps shaped like BloodHound nodes and edges, as PostgreSQL returns
// them, into the targets the driver uses: map[string]any for node and edge composites, and any for raw JSON result
// columns. The all case decodes every fixture per op. Set DAWGS_JSONB_SAMPLES to a file of jsonb documents, one per
// line, to add them as the samples case.
func BenchmarkJSONBPropertyDecoding(b *testing.B) {
	var (
		documents = loadJSONBPropertyFixtures(b)
		samples   = loadJSONBPropertySamples(b)
		sets      = make([]jsonbDocumentSet, 0, len(documents)+2)
		allSet    = jsonbDocumentSet{
			name: "all",
		}
	)

	for _, document := range documents {
		sets = append(sets, jsonbDocumentSet{
			name:      document.name,
			documents: [][]byte{document.data},
		})
		allSet.documents = append(allSet.documents, document.data)
	}

	sets = append(sets, allSet)

	if samples != nil {
		sets = append(sets, jsonbDocumentSet{
			name:      "samples",
			documents: samples,
		})
	}

	for _, set := range sets {
		var totalBytes int64

		for _, document := range set.documents {
			totalBytes += int64(len(document))
		}

		b.Run(set.name+"/map", func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(totalBytes)
			for b.Loop() {
				for _, document := range set.documents {
					var properties map[string]any
					if err := unmarshalJSONNumbers(document, &properties); err != nil {
						b.Fatal(err)
					}
				}
			}
		})

		b.Run(set.name+"/any", func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(totalBytes)
			for b.Loop() {
				for _, document := range set.documents {
					var value any
					if err := unmarshalJSONNumbers(document, &value); err != nil {
						b.Fatal(err)
					}
				}
			}
		})
	}
}
