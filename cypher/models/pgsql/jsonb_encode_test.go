package pgsql

import (
	"bytes"
	"encoding/json"
	"encoding/json/jsontext"
	jsonv2 "encoding/json/v2"
	"math"
	"slices"
	"testing"
	"time"

	"github.com/jackc/pgtype"
	"github.com/specterops/dawgs/graph"
	"github.com/stretchr/testify/require"
)

// canonicalJSON decodes encoded and encodes it again with encoding/json, which sorts object keys. Numbers keep their
// text through json.Number. Two encodings of the same value give the same result whatever their key order.
func canonicalJSON(tb testing.TB, encoded []byte) string {
	tb.Helper()

	var (
		decoder = json.NewDecoder(bytes.NewReader(encoded))
		decoded any
	)

	decoder.UseNumber()
	require.NoError(tb, decoder.Decode(&decoded), string(encoded))

	reencoded, err := json.Marshal(decoded)
	require.NoError(tb, err)
	return string(reencoded)
}

// sortedBytes returns the bytes of encoded in sorted order. Encodings that differ only in key order have the same
// sorted bytes, while a change in how any string or number is written does not.
func sortedBytes(encoded []byte) string {
	sorted := slices.Clone(encoded)
	slices.Sort(sorted)
	return string(sorted)
}

// requireEncodesLikeEncodingJSON requires jsonbEncodeOptions to give the same result as encoding/json for value,
// except for the order of object keys: the same error, or output with the same bytes that decodes to the same value.
func requireEncodesLikeEncodingJSON(tb testing.TB, value any) {
	tb.Helper()

	var (
		expected, expectedErr = json.Marshal(value)
		actual, actualErr     = jsonv2.Marshal(value, jsonbEncodeOptions)
	)

	if expectedErr != nil {
		require.Error(tb, actualErr)
		require.Equal(tb, expectedErr.Error(), actualErr.Error())
		return
	}

	require.NoError(tb, actualErr)
	require.Equal(tb, sortedBytes(expected), sortedBytes(actual), "expected %s, got %s", expected, actual)
	require.Equal(tb, canonicalJSON(tb, expected), canonicalJSON(tb, actual))
}

// TestEncodeJSONBMatchesEncodingJSON checks that jsonbEncodeOptions encode property maps, including edge cases for
// numbers, strings, raw messages and unsupported values, as encoding/json does apart from key order.
func TestEncodeJSONBMatchesEncodingJSON(t *testing.T) {
	t.Parallel()

	for _, testCase := range []struct {
		// name identifies the case in test output.
		name string

		// value is encoded by both encoding/json and jsonbEncodeOptions.
		value any
	}{
		{
			name:  "empty map",
			value: map[string]any{},
		},
		{
			name:  "nil map",
			value: map[string]any(nil),
		},
		{
			name:  "many keys",
			value: map[string]any{"objectid": "S-1-5-21-1", "name": "USER@CORP.LOCAL", "enabled": true, "admincount": false, "lastseen": "2026-01-01T00:00:00Z", "pwdlastset": int64(1681357992), "description": nil},
		},
		{
			name:  "nested maps",
			value: map[string]any{"outer": map[string]any{"b": 1, "a": map[string]any{"z": 1, "y": 2}}, "list": []any{map[string]any{"d": 1, "c": 2}}},
		},
		{
			name:  "slices",
			value: map[string]any{"strings": []string{"b", "a"}, "any": []any{1, "two", 3.5, nil, true}, "empty": []any{}, "nested nil": []string(nil)},
		},
		{
			name:  "integers",
			value: map[string]any{"int": 42, "min": int64(math.MinInt64), "max": int64(math.MaxInt64), "uint": uint64(math.MaxUint64), "int8": int8(-8)},
		},
		{
			name:  "floats",
			value: map[string]any{"tenth": 0.1, "large": 1e21, "small": 1e-7, "negative zero": math.Copysign(0, -1), "smallest": math.SmallestNonzeroFloat64, "largest": math.MaxFloat64, "float32": float32(0.1), "whole": 3.0},
		},
		{
			name:  "json number",
			value: map[string]any{"number": json.Number("12.50")},
		},
		{
			name:  "html characters",
			value: map[string]any{"html": "<script>a && b</script>", "<key>": "&"},
		},
		{
			name:  "line separators",
			value: map[string]any{"separators": "a\u2028b\u2029c"},
		},
		{
			name:  "invalid utf8",
			value: map[string]any{"invalid": "a\xffb", "\xfe": "key"},
		},
		{
			name:  "control characters",
			value: map[string]any{"control": "\x00\x01\x1f\t\n\r", "quotes": `"\`},
		},
		{
			name:  "unicode",
			value: map[string]any{"unicode": "Ünïcødé ✓ 𝄞"},
		},
		{
			name:  "time",
			value: map[string]any{"time": time.Date(2026, 1, 2, 3, 4, 5, 6, time.UTC)},
		},
		{
			name:  "raw message",
			value: map[string]any{"raw": json.RawMessage(`{"b": 1, "a": [2, 3]}`)},
		},
		{
			name:  "bytes",
			value: map[string]any{"bytes": []byte("bytes")},
		},
		{
			name:  "not a number",
			value: map[string]any{"nan": math.NaN()},
		},
		{
			name:  "infinity",
			value: map[string]any{"infinity": math.Inf(1)},
		},
		{
			name:  "channel",
			value: map[string]any{"channel": make(chan int)},
		},
		{
			name:  "invalid raw message",
			value: map[string]any{"raw": json.RawMessage(`{bad`)},
		},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			t.Parallel()
			requireEncodesLikeEncodingJSON(t, testCase.value)
		})
	}
}

// FuzzEncodeJSONBMatchesEncodingJSON checks that jsonbEncodeOptions encode any property map decoded from fuzzed JSON
// as encoding/json does apart from key order.
func FuzzEncodeJSONBMatchesEncodingJSON(f *testing.F) {
	for _, seed := range []string{
		`{}`,
		`{"name":"USER@CORP.LOCAL","enabled":true,"lastlogon":1681357992,"serviceprincipalnames":["HTTP/web01"]}`,
		`{"b":{"d":1,"c":[{"f":null,"e":0.1}]},"a":"<&>"}`,
		`{"\u2028":"\u2029","x":1e21,"y":-0.0,"z":"\ufffd"}`,
	} {
		f.Add([]byte(seed))
	}

	f.Fuzz(func(t *testing.T, data []byte) {
		var properties map[string]any

		if json.Unmarshal(data, &properties) != nil {
			return
		}

		requireEncodesLikeEncodingJSON(t, properties)
	})
}

// TestMapStringAnyToJSONBReplacesTopLevelNilSlices checks that MapStringAnyToJSONB stores top-level nil slices as
// empty arrays, changing the caller's map, and leaves nested nil slices as null.
func TestMapStringAnyToJSONBReplacesTopLevelNilSlices(t *testing.T) {
	t.Parallel()

	properties := map[string]any{"names": []string(nil), "nested": map[string]any{"names": []string(nil)}}

	encoded, err := MapStringAnyToJSONB(properties)
	require.NoError(t, err)
	require.Equal(t, pgtype.Present, encoded.Status)
	require.Equal(t, `{"names":[],"nested":{"names":null}}`, canonicalJSON(t, encoded.Bytes))
	require.Equal(t, []string{}, properties["names"])
}

// TestPropertiesToJSONB checks that nil properties encode as an empty object and that properties encode to their
// map's value.
func TestPropertiesToJSONB(t *testing.T) {
	t.Parallel()

	encoded, err := PropertiesToJSONB(nil)
	require.NoError(t, err)
	require.Equal(t, pgtype.JSONB{Bytes: []byte(`{}`), Status: pgtype.Present}, encoded)

	encoded, err = PropertiesToJSONB(graph.AsProperties(map[string]any{"b": 2, "a": 1}))
	require.NoError(t, err)
	require.Equal(t, `{"a":1,"b":2}`, canonicalJSON(t, encoded.Bytes))
}

// TestValueToJSONB checks that ValueToJSONB passes already encoded strings and byte slices through, encodes maps
// like encoding/json apart from key order, and reports encoding errors.
func TestValueToJSONB(t *testing.T) {
	t.Parallel()

	for _, testCase := range []struct {
		// name identifies the case in test output.
		name string

		// value is passed to ValueToJSONB.
		value any

		// expected is the jsonb parameter ValueToJSONB must return.
		expected pgtype.JSONB
	}{
		{
			name:     "nil",
			value:    nil,
			expected: pgtype.JSONB{Status: pgtype.Null},
		},
		{
			name:     "nil map",
			value:    map[string]any(nil),
			expected: pgtype.JSONB{Bytes: []byte(`null`), Status: pgtype.Present},
		},
		{
			name:     "string is already encoded",
			value:    `{"b": 1, "a": 2}`,
			expected: pgtype.JSONB{Bytes: []byte(`{"b": 1, "a": 2}`), Status: pgtype.Present},
		},
		{
			name:     "bytes are already encoded",
			value:    []byte(`[1, 2]`),
			expected: pgtype.JSONB{Bytes: []byte(`[1, 2]`), Status: pgtype.Present},
		},
		{
			name:     "scalar",
			value:    42,
			expected: pgtype.JSONB{Bytes: []byte(`42`), Status: pgtype.Present},
		},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			t.Parallel()

			encoded, err := ValueToJSONB(testCase.value)
			require.NoError(t, err)
			require.Equal(t, testCase.expected, encoded)
		})
	}

	encoded, err := ValueToJSONB(map[string]any{"b": "<2>", "a": 1})
	require.NoError(t, err)
	require.Equal(t, pgtype.Present, encoded.Status)
	require.Equal(t, `{"a":1,"b":"\u003c2\u003e"}`, canonicalJSON(t, encoded.Bytes))

	_, err = ValueToJSONB(map[string]any{"nan": math.NaN()})
	require.Error(t, err)
}

// TestNegotiateValueEncodesJSONBLikeEncodingJSON checks that query parameter maps and properties encode to exactly
// the bytes encoding/json produces, with sorted keys, every time.
func TestNegotiateValueEncodesJSONBLikeEncodingJSON(t *testing.T) {
	t.Parallel()

	var (
		values     = map[string]any{"name": "second", "rank": 2, "tags": []string(nil), "nested": map[string]any{"z": 1, "a": "<b>"}}
		properties = graph.AsProperties(map[string]any{"name": "second", "rank": 2, "enabled": true, "count": 3})
	)

	for _, value := range []any{values, properties} {
		var expectedValue = value
		if typedProperties, isProperties := value.(*graph.Properties); isProperties {
			expectedValue = typedProperties.MapOrEmpty()
		}

		// Query bindings are compared byte for byte, so translating the same query twice must bind the same bytes.
		// Map iteration order varies between runs, so encode enough times for unsorted keys to show up.
		for range 64 {
			negotiated, err := NegotiateValue(value)
			require.NoError(t, err)

			expected, err := json.Marshal(expectedValue)
			require.NoError(t, err)
			require.Equal(t, pgtype.JSONB{Bytes: expected, Status: pgtype.Present}, negotiated)
		}
	}
}

// labeledStruct is a struct property value whose encoded fields hold maps.
type labeledStruct struct {
	// Labels is encoded as an object.
	Labels map[string]any

	// Ignored is not encoded.
	Ignored map[string]any `json:"-"`

	// hidden is not encoded.
	hidden map[string]any
}

// embeddingStruct is a struct property value whose embedded struct's fields are encoded as its own.
type embeddingStruct struct {
	labeledStruct
}

// newCollidingBuiltMap returns the map that the MarshalJSONTo test types encode: two keys that collide once their invalid
// UTF-8 is replaced, and enough others for unsorted key order to vary between encodings.
func newCollidingBuiltMap() map[string]any {
	return map[string]any{"k\xff": "first", "k\xfe": "second", "a": 1, "b": 2, "c": 3, "d": 4, "e": 5, "f": 6}
}

// mapBuilder is a property value that encodes itself as a map it builds, with the encoder's options.
type mapBuilder struct{}

// MarshalJSONTo encodes newCollidingBuiltMap.
func (s mapBuilder) MarshalJSONTo(encoder *jsontext.Encoder) error {
	return jsonv2.MarshalEncode(encoder, newCollidingBuiltMap())
}

// namedMapBuilder is a string property value that encodes itself as a map it builds, with the encoder's options.
type namedMapBuilder string

// MarshalJSONTo encodes newCollidingBuiltMap.
func (s namedMapBuilder) MarshalJSONTo(encoder *jsontext.Encoder) error {
	return jsonv2.MarshalEncode(encoder, newCollidingBuiltMap())
}

// pointerMapBuilder is a property value that encodes itself as a map it builds only through a pointer, so the encoder
// calls its MarshalJSONTo method only for an addressable value, such as a slice element.
type pointerMapBuilder struct{}

// MarshalJSONTo encodes newCollidingBuiltMap.
func (s *pointerMapBuilder) MarshalJSONTo(encoder *jsontext.Encoder) error {
	return jsonv2.MarshalEncode(encoder, newCollidingBuiltMap())
}

// namedMapBuilderHolder is a struct property value with a field whose MarshalJSONTo method builds a map.
type namedMapBuilderHolder struct {
	// Built is encoded through its MarshalJSONTo method.
	Built namedMapBuilder
}

// TestJSONBWritesKeepCollidingNamesInOrder checks that keys whose invalid UTF-8 encodes to the same name are written
// in sorted order every time, top level or nested, so that PostgreSQL keeps the same value of the repeated name.
func TestJSONBWritesKeepCollidingNamesInOrder(t *testing.T) {
	t.Parallel()

	var (
		newValues = func() map[string]any {
			return map[string]any{
				"a\xff": 1, "a\xfe": 2, "b": 3, "c": 4, "d": 5, "e": 6, "f": 7, "g": 8,
				"nested": map[string]any{"x\xff": "first", "x\xfe": "second", "y": true, "z": false},
			}
		}
		writers = map[string]func(values map[string]any) (pgtype.JSONB, error){
			"MapStringAnyToJSONB": MapStringAnyToJSONB,
			"PropertiesToJSONB": func(values map[string]any) (pgtype.JSONB, error) {
				return PropertiesToJSONB(graph.AsProperties(values))
			},
			"ValueToJSONB": func(values map[string]any) (pgtype.JSONB, error) {
				return ValueToJSONB(values)
			},
		}
	)

	expected, err := json.Marshal(newValues())
	require.NoError(t, err)

	for name, write := range writers {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			// Map iteration order varies between runs, so encode enough times for unsorted keys to show up.
			for range 64 {
				encoded, err := write(newValues())
				require.NoError(t, err)
				require.Equal(t, string(expected), string(encoded.Bytes))
			}
		})
	}
}

// TestJSONBWritesKeepCollidingStructNamesInOrder checks that colliding names in maps held by struct fields are written
// in a fixed order when no other key in the property map is invalid UTF-8.
func TestJSONBWritesKeepCollidingStructNamesInOrder(t *testing.T) {
	t.Parallel()

	newValues := func() map[string]any {
		return map[string]any{
			"name":    "node",
			"struct":  labeledStruct{Labels: map[string]any{"s\xff": "first", "s\xfe": "second", "t": true}},
			"structs": []labeledStruct{{Labels: map[string]any{"u\xff": 1, "u\xfe": 2, "v": 3}}},
		}
	}

	expected, err := json.Marshal(newValues())
	require.NoError(t, err)

	// Map iteration order varies between runs, so encode enough times for unsorted keys to show up.
	for range 64 {
		encoded, err := MapStringAnyToJSONB(newValues())
		require.NoError(t, err)
		require.Equal(t, string(expected), string(encoded.Bytes))
	}
}

// TestJSONBWritesKeepMarshalerToNamesInOrder checks that colliding names in maps built by MarshalJSONTo methods are
// written in a fixed order when no other key in the property map is invalid UTF-8.
func TestJSONBWritesKeepMarshalerToNamesInOrder(t *testing.T) {
	t.Parallel()

	newValues := func() map[string]any {
		return map[string]any{
			"name":    "node",
			"built":   mapBuilder{},
			"holder":  namedMapBuilderHolder{},
			"pointer": []pointerMapBuilder{{}},
		}
	}

	expected, err := json.Marshal(newValues())
	require.NoError(t, err)

	// Map iteration order varies between runs, so encode enough times for unsorted keys to show up.
	for range 64 {
		encoded, err := MapStringAnyToJSONB(newValues())
		require.NoError(t, err)
		require.Equal(t, string(expected), string(encoded.Bytes))
	}
}

// TestEncoderSkipsUnaddressablePointerMarshalerTo checks the encoder rule the invalid UTF-8 key check follows: a
// MarshalJSONTo method with a pointer receiver is not called for a map value, which is not addressable.
func TestEncoderSkipsUnaddressablePointerMarshalerTo(t *testing.T) {
	t.Parallel()

	encoded, err := MapStringAnyToJSONB(map[string]any{"builders": map[string]pointerMapBuilder{"inner": {}}})
	require.NoError(t, err)
	require.JSONEq(t, `{"builders": {"inner": {}}}`, string(encoded.Bytes))
}

// countingMarshaler is a property value that counts how many times it is encoded.
type countingMarshaler struct {
	// calls is incremented by every MarshalJSON call.
	calls *int
}

// MarshalJSON counts the call and encodes the value as a fixed string.
func (s countingMarshaler) MarshalJSON() ([]byte, error) {
	*s.calls++
	return []byte(`"counted"`), nil
}

// TestJSONBWritesEncodeValuesOnce checks that node and edge writes encode every value once, whether or not the
// property map needs sorted keys, so MarshalJSON methods are never called twice.
func TestJSONBWritesEncodeValuesOnce(t *testing.T) {
	t.Parallel()

	for _, testCase := range []struct {
		// name identifies the case in test output.
		name string

		// properties are the other properties written alongside the counting value.
		properties map[string]any
	}{
		{
			name:       "valid keys",
			properties: map[string]any{"name": "node"},
		},
		{
			name:       "replacement character in a value",
			properties: map[string]any{"name": "a�b\xff"},
		},
		{
			name:       "invalid UTF-8 keys",
			properties: map[string]any{"a\xff": 1, "a\xfe": 2},
		},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			t.Parallel()

			var calls int

			testCase.properties["counted"] = countingMarshaler{calls: &calls}

			_, err := MapStringAnyToJSONB(testCase.properties)
			require.NoError(t, err)
			require.Equal(t, 1, calls)
		})
	}
}

// TestHasInvalidUTF8Key checks that the key check finds invalid UTF-8 keys in every kind of map the encoder writes as an
// object, at any depth, and ignores invalid UTF-8 in values.
func TestHasInvalidUTF8Key(t *testing.T) {
	t.Parallel()

	var (
		nestedMap  = map[string]any{"a\xff": 1}
		selfNested = map[string]any{}
	)

	selfNested["self"] = selfNested

	for _, testCase := range []struct {
		// name identifies the case in test output.
		name string

		// value is passed to hasInvalidUTF8Key.
		value any

		// expected is whether value holds an invalid UTF-8 key.
		expected bool
	}{
		{
			name:     "valid keys",
			value:    map[string]any{"name": "node", "tags": []string{"a"}, "nested": map[string]any{"b": 1}},
			expected: false,
		},
		{
			name:     "invalid UTF-8 in values only",
			value:    map[string]any{"name": "a\xff", "tags": []string{"b\xfe"}, "raw": json.RawMessage(`"�"`)},
			expected: false,
		},
		{
			name:     "top-level key",
			value:    map[string]any{"a\xff": 1},
			expected: true,
		},
		{
			name:     "nested map key",
			value:    map[string]any{"nested": nestedMap},
			expected: true,
		},
		{
			name:     "map inside a list",
			value:    map[string]any{"list": []any{1, nestedMap}},
			expected: true,
		},
		{
			name:     "typed map key",
			value:    map[string]any{"typed": map[string]string{"b\xfe": "c"}},
			expected: true,
		},
		{
			name:     "typed slice of maps",
			value:    map[string]any{"typed": []map[string]int{{"ok": 1}, {"d\xfd": 2}}},
			expected: true,
		},
		{
			name:     "pointer to a map",
			value:    map[string]any{"pointer": &nestedMap},
			expected: true,
		},
		{
			name:     "struct field",
			value:    map[string]any{"struct": labeledStruct{Labels: nestedMap}},
			expected: true,
		},
		{
			name:     "struct fields that are not encoded",
			value:    map[string]any{"struct": labeledStruct{Ignored: nestedMap, hidden: nestedMap}},
			expected: false,
		},
		{
			name:     "embedded struct field",
			value:    map[string]any{"struct": embeddingStruct{labeledStruct{Labels: nestedMap}}},
			expected: true,
		},
		{
			name:     "typed slice of structs",
			value:    map[string]any{"structs": []labeledStruct{{}, {Labels: nestedMap}}},
			expected: true,
		},
		{
			name:     "pointer to a struct",
			value:    map[string]any{"struct": &labeledStruct{Labels: nestedMap}},
			expected: true,
		},
		{
			name:     "time value",
			value:    map[string]any{"time": time.Date(2026, 12, 9, 0, 0, 0, 0, time.UTC)},
			expected: false,
		},
		{
			name:     "struct with a MarshalJSONTo method",
			value:    map[string]any{"built": mapBuilder{}},
			expected: true,
		},
		{
			name:     "named string with a MarshalJSONTo method",
			value:    map[string]any{"built": namedMapBuilder("value")},
			expected: true,
		},
		{
			name:     "struct field with a MarshalJSONTo method",
			value:    map[string]any{"holder": namedMapBuilderHolder{}},
			expected: true,
		},
		{
			name:     "slice element with a pointer receiver MarshalJSONTo method",
			value:    map[string]any{"builders": []pointerMapBuilder{{}}},
			expected: true,
		},
		{
			name:     "pointer to a value with a pointer receiver MarshalJSONTo method",
			value:    map[string]any{"builder": &pointerMapBuilder{}},
			expected: true,
		},
		{
			name:     "map value with an unused pointer receiver MarshalJSONTo method",
			value:    map[string]any{"builders": map[string]pointerMapBuilder{"inner": {}}},
			expected: false,
		},
		{
			name:     "map that contains itself",
			value:    selfNested,
			expected: true,
		},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			t.Parallel()
			require.Equal(t, testCase.expected, hasInvalidUTF8Key(testCase.value, 0))
		})
	}
}

// TestMapStringAnyToJSONBRejectsCyclicMap checks that a property map that contains itself is reported as an encoding
// error rather than exhausting the stack.
func TestMapStringAnyToJSONBRejectsCyclicMap(t *testing.T) {
	t.Parallel()

	properties := map[string]any{}
	properties["self"] = properties

	_, err := MapStringAnyToJSONB(properties)
	require.Error(t, err)
}
