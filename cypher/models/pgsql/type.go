package pgsql

import (
	"bytes"
	"encoding/json"
	jsonv2 "encoding/json/v2"
	"strconv"
	"strings"
	"sync"
	"unicode/utf8"

	"reflect"

	"github.com/jackc/pgtype"
	"github.com/specterops/dawgs/graph"
)

var (
	// jsonbEncodeOptions encode values for jsonb parameters exactly as encoding/json does, except that map keys are
	// written in map iteration order instead of sorted. jsonb does not keep the key order of its input, so the stored
	// value is the same and sorting keys is wasted work.
	jsonbEncodeOptions = jsonv2.JoinOptions(json.DefaultOptionsV1(), jsonv2.Deterministic(false))

	// deterministicJSONBEncodeOptions encode values exactly as encoding/json does, including sorted map keys. Query
	// parameters use them so that translating the same query twice binds the same bytes.
	deterministicJSONBEncodeOptions = json.DefaultOptionsV1()

	// marshalerToType is the interface through which a value encodes itself with the encoder's own options.
	marshalerToType = reflect.TypeFor[jsonv2.MarshalerTo]()

	// marshalerToMethodsByType caches the marshalerToMethods of each type the invalid UTF-8 key check meets.
	marshalerToMethodsByType sync.Map
)

// marshalerToMethods records which method sets of a type include MarshalJSONTo.
type marshalerToMethods struct {
	// onValue is set when the type itself implements jsonv2.MarshalerTo.
	onValue bool

	// onPointer is set when a pointer to the type implements jsonv2.MarshalerTo, which includes every type that sets
	// onValue.
	onPointer bool
}

// maxInvalidUTF8KeyDepth matches the nesting limit of the JSON encoder. hasInvalidUTF8Key stops at this depth and
// reports true, so a value nested deeper, or one that contains itself, is left to the sorted encoding to reject.
const maxInvalidUTF8KeyDepth = 10000

// hasInvalidUTF8Key reports whether value holds, at any depth, a map with a string key that is not valid UTF-8.
// Encoding replaces invalid UTF-8 with U+FFFD, so only such keys can encode to the same name as another key of their
// map. A value with a MarshalJSONTo method that the encoder calls is reported as holding such a key: the method
// receives the encoder's options and may encode maps the walk cannot see, so only sorted keys keep them in a fixed
// order. Values of other kinds are not inspected. Maps, slices and structs are inspected even when their type has a
// MarshalJSON, MarshalText or AppendText method: the walk never calls the method, and an unneeded sort only costs
// speed. depth is the nesting depth of value.
func hasInvalidUTF8Key(value any, depth int) bool {
	if depth > maxInvalidUTF8KeyDepth {
		return true
	}

	switch typedValue := value.(type) {
	case map[string]any:
		for key, memberValue := range typedValue {
			if !utf8.ValidString(key) || hasInvalidUTF8Key(memberValue, depth+1) {
				return true
			}
		}

		return false

	case []any:
		for _, elementValue := range typedValue {
			if hasInvalidUTF8Key(elementValue, depth+1) {
				return true
			}
		}

		return false

	case nil, string, bool, int, int64, float64, []string:
		return false

	default:
		return reflectedValueHasInvalidUTF8Key(reflect.ValueOf(value), depth)
	}
}

// reflectedValueHasInvalidUTF8Key is hasInvalidUTF8Key for values of types other than map[string]any and []any. It
// descends only into maps, slices, arrays, structs, interfaces and pointers, the kinds that can hold a map. In a struct
// it inspects the fields encoding writes: exported and embedded fields that are not tagged json:"-".
func reflectedValueHasInvalidUTF8Key(reflectedValue reflect.Value, depth int) bool {
	if depth > maxInvalidUTF8KeyDepth {
		return true
	}

	if hasMarshalerTo(reflectedValue) {
		return true
	}

	switch reflectedValue.Kind() {
	case reflect.Map:
		var (
			mapType       = reflectedValue.Type()
			hasStringKeys = mapType.Key().Kind() == reflect.String
			canHoldMap    = typeCanHoldMap(mapType.Elem())
		)

		if !hasStringKeys && !canHoldMap {
			return false
		}

		for iterator := reflectedValue.MapRange(); iterator.Next(); {
			if hasStringKeys && !utf8.ValidString(iterator.Key().String()) {
				return true
			}

			if canHoldMap && reflectedValueHasInvalidUTF8Key(iterator.Value(), depth+1) {
				return true
			}
		}

	case reflect.Slice, reflect.Array:
		if !typeCanHoldMap(reflectedValue.Type().Elem()) {
			return false
		}

		for index := range reflectedValue.Len() {
			if reflectedValueHasInvalidUTF8Key(reflectedValue.Index(index), depth+1) {
				return true
			}
		}

	case reflect.Struct:
		structType := reflectedValue.Type()

		for index := range structType.NumField() {
			field := structType.Field(index)

			if (!field.IsExported() && !field.Anonymous) || field.Tag.Get("json") == "-" || !typeCanHoldMap(field.Type) {
				continue
			}

			if reflectedValueHasInvalidUTF8Key(reflectedValue.Field(index), depth+1) {
				return true
			}
		}

	case reflect.Interface, reflect.Pointer:
		if !reflectedValue.IsNil() {
			return reflectedValueHasInvalidUTF8Key(reflectedValue.Elem(), depth+1)
		}
	}

	return false
}

// hasMarshalerTo reports whether the encoder calls a MarshalJSONTo method of reflectedValue. Like the encoder, it looks
// for the method on the values that pointers and interfaces hold rather than on the pointers and interfaces
// themselves, and counts a pointer receiver method only for an addressable value.
func hasMarshalerTo(reflectedValue reflect.Value) bool {
	switch reflectedValue.Kind() {
	case reflect.Invalid, reflect.Interface, reflect.Pointer:
		return false
	}

	methods := marshalerToMethodsOf(reflectedValue.Type())
	return methods.onValue || (methods.onPointer && reflectedValue.CanAddr())
}

// marshalerToMethodsOf returns the marshalerToMethods of valueType, from marshalerToMethodsByType when it is cached.
func marshalerToMethodsOf(valueType reflect.Type) marshalerToMethods {
	if cached, found := marshalerToMethodsByType.Load(valueType); found {
		return cached.(marshalerToMethods)
	}

	methods := marshalerToMethods{
		onValue:   valueType.Implements(marshalerToType),
		onPointer: reflect.PointerTo(valueType).Implements(marshalerToType),
	}

	marshalerToMethodsByType.Store(valueType, methods)
	return methods
}

// typeCanHoldMap reports whether a value of valueType can be or contain a map that encoding writes as an object, or
// can have a MarshalJSONTo method that writes one.
func typeCanHoldMap(valueType reflect.Type) bool {
	return kindCanHoldMap(valueType.Kind()) || marshalerToMethodsOf(valueType).onPointer
}

// kindCanHoldMap reports whether a value of kind can be or contain a map that encoding writes as an object.
func kindCanHoldMap(kind reflect.Kind) bool {
	switch kind {
	case reflect.Map, reflect.Slice, reflect.Array, reflect.Struct, reflect.Interface, reflect.Pointer:
		return true
	default:
		return false
	}
}

// marshalJSONBUnsorted encodes value once for a node or edge write. Distinct map keys with invalid UTF-8 can encode to
// the same name, and PostgreSQL keeps the last of repeated names, so their order decides the stored value. A value
// that holds such a key is encoded with sorted keys, which keeps the winner the same each time; every other value is
// encoded with jsonbEncodeOptions.
func marshalJSONBUnsorted(value any) ([]byte, error) {
	if hasInvalidUTF8Key(value, 0) {
		return jsonv2.Marshal(value, deterministicJSONBEncodeOptions)
	}

	return jsonv2.Marshal(value, jsonbEncodeOptions)
}

// ValueToJSONB converts value to a jsonb parameter. Maps are encoded with marshalJSONBUnsorted; pgtype.JSONB.Set handles
// every other value, which keeps strings and byte slices as already encoded JSON.
func ValueToJSONB(value any) (pgtype.JSONB, error) {
	var jsonbArgument pgtype.JSONB

	if typedValue, isMap := value.(map[string]any); !isMap {
		return jsonbArgument, jsonbArgument.Set(value)
	} else if encoded, err := marshalJSONBUnsorted(typedValue); err != nil {
		return pgtype.JSONB{}, err
	} else {
		return jsonbArgument, jsonbArgument.Set(encoded)
	}
}

func Int32SliceToInt4Array(value []int32) (pgtype.Int4Array, error) {
	var pgInt4Array pgtype.Int4Array

	return pgInt4Array, pgInt4Array.Set(value)
}

func IDSliceToInt8Array(value []graph.ID) (pgtype.Int8Array, error) {
	var pgInt8Array pgtype.Int8Array

	return pgInt8Array, pgInt8Array.Set(value)
}

func StringSliceToTextArray(values []string) (pgtype.TextArray, error) {
	var pgTextArray pgtype.TextArray
	return pgTextArray, pgTextArray.Set(values)
}

// MapStringAnyToJSONB converts values to a jsonb parameter for a node or edge write. Map keys are not sorted unless
// values holds a key that is not valid UTF-8; see marshalJSONBUnsorted. It changes values: every top-level nil slice
// is replaced with an empty slice, so that it is stored as [] rather than null.
func MapStringAnyToJSONB(values map[string]any) (pgtype.JSONB, error) {
	return mapStringAnyToJSONB(values, false)
}

// mapStringAnyToJSONBDeterministic converts values to a jsonb query parameter with the bytes encoding/json would
// produce, so that bindings for the same values are byte for byte equal. Like MapStringAnyToJSONB, it replaces
// every top-level nil slice in values with an empty slice.
func mapStringAnyToJSONBDeterministic(values map[string]any) (pgtype.JSONB, error) {
	return mapStringAnyToJSONB(values, true)
}

// mapStringAnyToJSONB encodes values once into a jsonb parameter, with sorted keys when alwaysSortKeys is set or when
// values holds a key that is not valid UTF-8 (see marshalJSONBUnsorted), and with jsonbEncodeOptions otherwise. It
// first replaces every top-level nil slice in values with an empty slice of the same type, changing the caller's map,
// so that those properties are stored as [] rather than null. Nested nil slices are left as they are.
func mapStringAnyToJSONB(values map[string]any, alwaysSortKeys bool) (pgtype.JSONB, error) {
	var (
		jsonb    pgtype.JSONB
		sortKeys = alwaysSortKeys
		options  = jsonbEncodeOptions
	)

	for key, value := range values {
		// The top-level keys are checked here, in the loop that already visits them, rather than by a second walk.
		if !sortKeys && (!utf8.ValidString(key) || hasInvalidUTF8Key(value, 1)) {
			sortKeys = true
		}

		reflectValue := reflect.ValueOf(value)

		if reflectValue.Kind() == reflect.Slice {
			if reflectValue.IsNil() {
				// Nil slices are not encoded by the sql driver to an empty array but rather as a JSON `null`. To avoid this, replace any
				// nil slice reference with a new 0 capacity allocation.
				values[key] = reflect.MakeSlice(reflectValue.Type(), 0, 0).Interface()
			}
		}
	}

	if sortKeys {
		options = deterministicJSONBEncodeOptions
	}

	if encoded, err := jsonv2.Marshal(values, options); err != nil {
		return pgtype.JSONB{}, err
	} else {
		return jsonb, jsonb.Set(encoded)
	}
}

// PropertiesToJSONB converts properties to a jsonb parameter for a node or edge write. See MapStringAnyToJSONB, which
// replaces top-level nil slices in the properties' map.
func PropertiesToJSONB(properties *graph.Properties) (pgtype.JSONB, error) {
	return MapStringAnyToJSONB(properties.MapOrEmpty())
}

func DeletedPropertiesToString(properties *graph.Properties) string {
	if properties == nil {
		return "{}"
	}

	deleted := properties.DeletedProperties()
	quoted := make([]string, 0, len(deleted))

	for _, prop := range deleted {
		quoted = append(quoted, strconv.Quote(prop))
	}

	return "{" + strings.Join(quoted, ",") + "}"
}

func JSONBToProperties(jsonb pgtype.JSONB) (*graph.Properties, error) {
	propertiesMap := make(map[string]any)

	if err := jsonb.AssignTo(&propertiesMap); err != nil {
		return nil, err
	}

	return graph.AsProperties(propertiesMap), nil
}

func MatcherAsJSONB(fieldName string, value any) (pgtype.JSONB, error) {
	var (
		matcher      = bytes.Buffer{}
		jsonbMatcher = pgtype.JSONB{}
	)

	// Prepare the JSONB matcher
	if marshalledValue, err := json.Marshal(value); err != nil {
		return jsonbMatcher, err
	} else {
		matcher.WriteString(`{"`)
		matcher.WriteString(fieldName)
		matcher.WriteString(`":`)
		matcher.Write(marshalledValue)
		matcher.WriteString(`}`)
	}

	return ValueToJSONB(matcher.Bytes())
}

func MustMatcherAsJSONB(fieldName string, value any) pgtype.JSONB {
	if jsonbMatcher, err := MatcherAsJSONB(fieldName, value); err != nil {
		panic(err)
	} else {
		return jsonbMatcher
	}
}
