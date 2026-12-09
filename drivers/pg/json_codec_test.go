package pg

import (
	"encoding/json"
	"encoding/json/jsontext"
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

// exactJSONDifferentialInputs are documents where decodeExactJSON and unmarshalJSONNumbersCompatible could differ.
var exactJSONDifferentialInputs = []string{
	`0`, `-0`, `1`, `-1`, `1.0`, `-0.0`, `1e3`, `1E3`, `1e-3`, `0.1`, `123456789.123456789`,
	`9223372036854775807`, `-9223372036854775808`, `9223372036854775808`, `-9223372036854775809`,
	`1e308`, `1e309`, `-1e309`, `1e-400`, `4611686018427387905`, `[4611686018427387905, 4.611686018427387905e18]`,
	`"text"`, `""`, `"é😀\n\t\"\\\/"`, `"\ud800"`, `"\udc00x"`, "\"\xff\xfe\"", "\"a\x7fb\"",
	`true`, `false`, `null`, `[]`, `{}`, `[[]]`, `{"a":{}}`, `[null,true,false,1,"x",[2],{"k":3}]`,
	`{"a":1,"a":2}`, `{"a":{"x":1},"a":{"y":2}}`, `{"a":[1],"a":null}`, "{\"\xff\":1}", `{"":0}`,
	`{"lastseen": "2026-01-01T00:00:00Z", "objectid": "S-1-5-21", "whencreated": 1681357992, "flag": true}`,
	" \n\t{\"padded\": 1}\r\n ",
	``, ` `, `{`, `[1,]`, `{"a" 1}`, `tru`, `01`, `1.`, `.5`, `+1`, `NaN`, `"unterminated`, "\"bad\x01control\"",
	`42 true`, `42 trailing`, `{} {}`, `[] x`,
	`{"a": 1e309, "b": 99999999999999999999, "c": {"d": -1e309, "e": 1e400}}`,
	`{"0":10e000, "0":100000000000000000000, "0": {"0": 10000, "0":1000}}`,
}

// requireExactJSONMatchesCompatible requires decodeExactJSON to give unmarshalJSONNumbersCompatible's result for
// data, or to decline data, and unmarshalJSONNumbers to give the original result or error for every untyped target.
func requireExactJSONMatchesCompatible(t *testing.T, data []byte) {
	t.Helper()

	var (
		compatibleValue any
		compatibleErr   = unmarshalJSONNumbersCompatible(data, &compatibleValue)
		exactValue, ok  = decodeExactJSON(data)
	)

	if ok {
		require.NoError(t, compatibleErr, "decodeExactJSON accepted input encoding/json rejects: %q", data)
		require.Equal(t, compatibleValue, exactValue, "input %q", data)
	} else if compatibleErr == nil {
		// unmarshalJSONNumbers decodes with encoding/json after a decline, so a decline should only happen for input
		// that fails anyway; otherwise a successful json or jsonb read decodes twice. The one accepted exception is an
		// object that repeats a name: encoding/json keeps the last value and converts numbers afterwards, so an
		// out-of-range number that a later value replaces is no error there, while decodeExactJSON declines it.
		// Repeated names do not occur in stored property maps, and the fallback still gives the same result.
		repeatsNames := !jsontext.Value(data).IsValid(jsontext.AllowInvalidUTF8(true))
		require.True(t, repeatsNames, "decodeExactJSON declined input encoding/json accepts: %q", data)
	}

	var (
		anyValue           any
		mapValue           map[string]any
		listValue          []any
		compatibleMapValue map[string]any
		compatibleList     []any
		anyErr             = unmarshalJSONNumbers(data, &anyValue)
		mapErr             = unmarshalJSONNumbers(data, &mapValue)
		listErr            = unmarshalJSONNumbers(data, &listValue)
		compatibleMapErr   = unmarshalJSONNumbersCompatible(data, &compatibleMapValue)
		compatibleListErr  = unmarshalJSONNumbersCompatible(data, &compatibleList)
	)

	requireSameResult(t, data, compatibleValue, compatibleErr, anyValue, anyErr)
	requireSameResult(t, data, compatibleMapValue, compatibleMapErr, mapValue, mapErr)
	requireSameResult(t, data, compatibleList, compatibleListErr, listValue, listErr)

	// A decoded document that does not fit a map or slice destination also falls back to encoding/json, which must
	// then fail as well.
	if ok {
		switch exactValue.(type) {
		case map[string]any:
			require.Error(t, compatibleListErr, "object decoded into a slice: %q", data)
		case []any:
			require.Error(t, compatibleMapErr, "array decoded into a map: %q", data)
		case nil:
		default:
			require.Error(t, compatibleMapErr, "scalar decoded into a map: %q", data)
			require.Error(t, compatibleListErr, "scalar decoded into a slice: %q", data)
		}
	}
}

// requireSameResult requires actual and actualErr to match the expected result for data: the same error text when
// expectedErr is set, and otherwise no error and an equal value.
func requireSameResult[T any](t *testing.T, data []byte, expected T, expectedErr error, actual T, actualErr error) {
	t.Helper()

	if expectedErr != nil {
		require.Error(t, actualErr, "input %q", data)
		require.Equal(t, expectedErr.Error(), actualErr.Error(), "input %q", data)
		return
	}

	require.NoError(t, actualErr, "input %q", data)
	require.Equal(t, expected, actual, "input %q", data)
}

// TestDecodeExactJSONMatchesCompatible checks the single-pass decoder against the original encoding/json decoder for
// the differential inputs and every property fixture, and requires every fixture to decode on the single-pass path.
func TestDecodeExactJSONMatchesCompatible(t *testing.T) {
	for _, input := range exactJSONDifferentialInputs {
		requireExactJSONMatchesCompatible(t, []byte(input))
	}

	for _, document := range loadJSONBPropertyFixtures(t) {
		requireExactJSONMatchesCompatible(t, document.data)

		_, decoded := decodeExactJSON(document.data)
		require.True(t, decoded, "fixture %s must decode on the single-pass path", document.name)
	}
}

// FuzzDecodeExactJSONMatchesCompatible checks the single-pass decoder against the original encoding/json decoder for
// arbitrary input, seeded with the differential inputs.
func FuzzDecodeExactJSONMatchesCompatible(f *testing.F) {
	for _, input := range exactJSONDifferentialInputs {
		f.Add([]byte(input))
	}

	f.Fuzz(func(t *testing.T, data []byte) {
		requireExactJSONMatchesCompatible(t, data)
	})
}

// TestUnmarshalJSONNumbersMergesIntoExistingMap checks that decoding an object into a non-nil map adds and replaces
// members as encoding/json does, and that null sets the map to nil.
func TestUnmarshalJSONNumbersMergesIntoExistingMap(t *testing.T) {
	var (
		properties = map[string]any{"kept": "value", "replaced": int64(1)}
		compatible = map[string]any{"kept": "value", "replaced": int64(1)}
		document   = []byte(`{"replaced": 2, "added": [3]}`)
	)

	require.NoError(t, unmarshalJSONNumbers(document, &properties))
	require.NoError(t, unmarshalJSONNumbersCompatible(document, &compatible))
	require.Equal(t, compatible, properties)
	require.Equal(t, map[string]any{"kept": "value", "replaced": int64(2), "added": []any{int64(3)}}, properties)

	require.NoError(t, unmarshalJSONNumbers([]byte(`null`), &properties))
	require.Nil(t, properties)
}

// TestDecodeExactJSONDoesNotAliasInput checks that decoded strings are copies, so changing the input afterwards does
// not change the decoded value.
func TestDecodeExactJSONDoesNotAliasInput(t *testing.T) {
	var document = []byte(`{"name": "node", "kinds": ["Base"]}`)

	value, decoded := decodeExactJSON(document)
	require.True(t, decoded)

	for index := range document {
		document[index] = 'x'
	}

	require.Equal(t, map[string]any{"name": "node", "kinds": []any{"Base"}}, value)
}
