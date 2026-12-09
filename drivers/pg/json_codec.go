package pg

import (
	"bytes"
	"encoding/json"
	"encoding/json/jsontext"
	"errors"
	"fmt"
	"io"
	"maps"
	"strconv"
	"sync"

	"github.com/jackc/pgx/v5/pgtype"
	"github.com/specterops/dawgs/internal/jsonutil"
)

// installJSONCodecs must run before loading composites: their property fields
// retain pointers to the registered JSONB type. Array element types do too.
func installJSONCodecs(typeMap *pgtype.Map) {
	for _, definition := range []struct {
		name          string
		oid, arrayOID uint32
		codec         pgtype.Codec
	}{
		{"json", pgtype.JSONOID, pgtype.JSONArrayOID, &pgtype.JSONCodec{Marshal: json.Marshal, Unmarshal: unmarshalJSONNumbers}},
		{"jsonb", pgtype.JSONBOID, pgtype.JSONBArrayOID, &pgtype.JSONBCodec{Marshal: json.Marshal, Unmarshal: unmarshalJSONNumbers}},
	} {
		dataType := &pgtype.Type{Name: definition.name, OID: definition.oid, Codec: definition.codec}
		typeMap.RegisterType(dataType)
		typeMap.RegisterType(&pgtype.Type{
			Name: "_" + definition.name, OID: definition.arrayOID,
			Codec: &pgtype.ArrayCodec{ElementType: dataType},
		})
	}
}

// unmarshalJSONNumbers preserves int64 integers in the untyped destinations
// used by Rows.Values and graph property composites. Explicitly typed pgx scan
// destinations keep encoding/json's normal conversion and unmarshaler behavior.
//
// Untyped destinations are decoded in a single pass by decodeExactJSON. Input it
// does not accept, which includes every input that is an error, is decoded by
// unmarshalJSONNumbersCompatible so that errors are unchanged.
func unmarshalJSONNumbers(data []byte, target any) error {
	switch destination := target.(type) {
	case *any:
		if decodedValue, decoded := decodeExactJSON(data); decoded {
			*destination = decodedValue
			return nil
		}
	case *map[string]any:
		if decodedValue, decoded := decodeExactJSON(data); decoded {
			switch typedValue := decodedValue.(type) {
			case map[string]any:
				// encoding/json decodes an object into an existing map by adding its members.
				if *destination == nil {
					*destination = typedValue
				} else {
					maps.Copy(*destination, typedValue)
				}
				return nil
			case nil:
				*destination = nil
				return nil
			}
		}
	case *[]any:
		if decodedValue, decoded := decodeExactJSON(data); decoded {
			switch typedValue := decodedValue.(type) {
			case []any:
				*destination = typedValue
				return nil
			case nil:
				*destination = nil
				return nil
			}
		}
	default:
		return json.Unmarshal(data, target)
	}

	return unmarshalJSONNumbersCompatible(data, target)
}

// exactJSONDecoder is a pooled decoder for decodeExactJSON.
type exactJSONDecoder struct {
	// decoder reads one document per use and is reset to emptyJSONInput before it returns to the pool.
	decoder *jsontext.Decoder
}

var (
	// exactJSONDecoderOptions accept repeated names and invalid UTF-8, as encoding/json does.
	exactJSONDecoderOptions = []jsontext.Options{jsontext.AllowDuplicateNames(true), jsontext.AllowInvalidUTF8(true)}

	// emptyJSONInput is what pooled decoders read between uses, so the pool never retains a caller's data.
	emptyJSONInput = new(bytes.Buffer)

	// exactJSONDecoders holds idle exactJSONDecoder values, so decodeExactJSON does not allocate a decoder per call.
	exactJSONDecoders = sync.Pool{
		New: func() any {
			return &exactJSONDecoder{decoder: jsontext.NewDecoder(emptyJSONInput, exactJSONDecoderOptions...)}
		},
	}
)

// decodeExactJSON decodes one JSON document into the values encoding/json produces for an untyped destination,
// except that each number becomes an int64 when its text has no '.', 'e' or 'E' and a float64 otherwise, as
// jsonutil.NormalizeNumbers converts them. A repeated object name keeps its last value. It reports false, without
// an error, for anything else: malformed input, trailing values, and numbers outside the int64 or float64 range.
//
// The decoder reads data in place, and every returned string is a copy, so the result does not alias data.
func decodeExactJSON(data []byte) (any, bool) {
	var (
		pooledDecoder = exactJSONDecoders.Get().(*exactJSONDecoder)
		decodedValue  any
		err           error
		atEnd         bool
		reader        = bytes.NewBuffer(data)
	)

	pooledDecoder.decoder.Reset(reader, exactJSONDecoderOptions...)

	if decodedValue, err = readExactJSONValue(pooledDecoder.decoder); err == nil {
		_, endErr := pooledDecoder.decoder.ReadToken()
		atEnd = errors.Is(endErr, io.EOF)
	}

	pooledDecoder.decoder.Reset(emptyJSONInput, exactJSONDecoderOptions...)
	exactJSONDecoders.Put(pooledDecoder)

	return decodedValue, err == nil && atEnd
}

// readExactJSONValue reads the next complete value from decoder. See decodeExactJSON.
func readExactJSONValue(decoder *jsontext.Decoder) (any, error) {
	switch decoder.PeekKind() {
	case jsontext.KindBeginObject:
		if _, err := decoder.ReadToken(); err != nil {
			return nil, err
		}

		object := map[string]any{}

		for decoder.PeekKind() != jsontext.KindEndObject {
			nameToken, err := decoder.ReadToken()
			if err != nil {
				return nil, err
			}

			// A token is only valid until the next read, so take the name before reading its value.
			name := nameToken.String()

			memberValue, err := readExactJSONValue(decoder)
			if err != nil {
				return nil, err
			}

			object[name] = memberValue
		}

		_, err := decoder.ReadToken()
		return object, err

	case jsontext.KindBeginArray:
		if _, err := decoder.ReadToken(); err != nil {
			return nil, err
		}

		array := []any{}

		for decoder.PeekKind() != jsontext.KindEndArray {
			elementValue, err := readExactJSONValue(decoder)
			if err != nil {
				return nil, err
			}

			array = append(array, elementValue)
		}

		_, err := decoder.ReadToken()
		return array, err

	case jsontext.KindNumber:
		rawNumber, err := decoder.ReadValue()
		if err != nil {
			return nil, err
		}

		// The rules for integers and decimals are jsonutil.NormalizeNumbers', so both decoding paths agree.
		numberText := string(rawNumber)
		if !jsonutil.IsIntegerNumber(numberText) {
			return strconv.ParseFloat(numberText, 64)
		}

		return strconv.ParseInt(numberText, 10, 64)

	default:
		token, err := decoder.ReadToken()
		if err != nil {
			return nil, err
		}

		switch token.Kind() {
		case jsontext.KindString:
			return token.String(), nil
		case jsontext.KindTrue:
			return true, nil
		case jsontext.KindFalse:
			return false, nil
		case jsontext.KindNull:
			return nil, nil
		default:
			return nil, fmt.Errorf("unexpected JSON token %s", token.Kind())
		}
	}
}

// unmarshalJSONNumbersCompatible is the original implementation of unmarshalJSONNumbers for untyped destinations:
// encoding/json with json.Number, followed by jsonutil.NormalizeNumbers. It decodes the input decodeExactJSON
// does not, so errors and results for that input are unchanged.
func unmarshalJSONNumbersCompatible(data []byte, target any) error {
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	if err := decoder.Decode(target); err != nil {
		return err
	}
	if err := decoder.Decode(new(any)); err != io.EOF {
		if err != nil {
			return err
		}
		return fmt.Errorf("unexpected trailing JSON value")
	}

	switch destination := target.(type) {
	case *any:
		value, err := jsonutil.NormalizeNumbers(*destination)
		if err != nil {
			return err
		}
		*destination = value
	case *map[string]any:
		_, err := jsonutil.NormalizeNumbers(*destination)
		return err
	case *[]any:
		_, err := jsonutil.NormalizeNumbers(*destination)
		return err
	}
	return nil
}
