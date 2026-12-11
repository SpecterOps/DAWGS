// Package jsonutil provides shared JSON numeric conversions.
package jsonutil

import (
	"encoding/json"
	"fmt"
	"strings"
)

// nonIntegerNumberCharacters are the characters that make a JSON number token a decimal or exponent value rather
// than an integer.
const nonIntegerNumberCharacters = ".eE"

// IsIntegerNumber reports whether text, a valid JSON number token, is written as an integer: it has no fraction and
// no exponent. Integer tokens decode to int64 and every other number decodes to float64.
func IsIntegerNumber(text string) bool {
	return !strings.ContainsAny(text, nonIntegerNumberCharacters)
}

// NormalizeNumbers replaces json.Number values in a decoded JSON value with
// driver-compatible numbers. Integer tokens must fit int64; decimal and exponent
// tokens use float64. Maps and slices are updated in place and may be partially
// normalized on error. Callers must discard the decoded record on error. When
// several object properties fail, the error names the least key, so the same
// input always reports the same error.
func NormalizeNumbers(value any) (any, error) {
	switch typed := value.(type) {
	case json.Number:
		if IsIntegerNumber(string(typed)) {
			integer, err := typed.Int64()
			if err != nil {
				return nil, fmt.Errorf("JSON integer outside signed 64-bit range: %w", err)
			}
			return integer, nil
		}
		decimal, err := typed.Float64()
		if err != nil {
			return nil, fmt.Errorf("JSON number outside float64 range: %w", err)
		}
		return decimal, nil
	case map[string]any:
		var (
			failedKey string
			failedErr error
		)

		for key, item := range typed {
			// Map iteration order is random. After a failure, only a lesser key can change which error is reported.
			if failedErr != nil && key >= failedKey {
				continue
			}

			normalized, err := NormalizeNumbers(item)
			if err != nil {
				failedKey, failedErr = key, err
				continue
			}
			typed[key] = normalized
		}

		if failedErr != nil {
			return nil, fmt.Errorf("property %q: %w", failedKey, failedErr)
		}
	case []any:
		for index, item := range typed {
			normalized, err := NormalizeNumbers(item)
			if err != nil {
				return nil, fmt.Errorf("index %d: %w", index, err)
			}
			typed[index] = normalized
		}
	}
	return value, nil
}
