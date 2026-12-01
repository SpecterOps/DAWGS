package pgsql

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// TestValidIdentifierName preserves byte boundaries and decoded quoted spelling
// without trimming, folding case or treating punctuation as unquoted SQL syntax.
func TestValidIdentifierName(t *testing.T) {
	for _, test := range []struct {
		// name identifies the identifier contract boundary under test.
		name string

		// identifier is the decoded spelling supplied to the shared validator.
		identifier string

		// valid states whether SQL can retain the complete supplied name.
		valid bool
	}{
		{
			name: "empty",
		},
		{
			name:       "ordinary",
			identifier: "hop_count",
			valid:      true,
		},
		{
			name:       "mixed case",
			identifier: "HopCount",
			valid:      true,
		},
		{
			name:       "quoted punctuation",
			identifier: "a\"b`c.d",
			valid:      true,
		},
		{
			name:       "whitespace",
			identifier: " ",
			valid:      true,
		},
		{
			name:       "newline",
			identifier: "a\nb",
			valid:      true,
		},
		{
			name:       "no encoding normalization",
			identifier: string([]byte{0xff}),
			valid:      true,
		},
		{
			name:       "ASCII boundary",
			identifier: strings.Repeat("x", MaxIdentifierBytes),
			valid:      true,
		},
		{
			name:       "ASCII overflow",
			identifier: strings.Repeat("x", MaxIdentifierBytes+1),
		},
		{
			name:       "no trimming",
			identifier: strings.Repeat("x", MaxIdentifierBytes) + " ",
		},
		{
			name:       "Unicode boundary",
			identifier: strings.Repeat("é", MaxIdentifierBytes/2) + "x",
			valid:      true,
		},
		{
			name:       "Unicode overflow",
			identifier: strings.Repeat("é", MaxIdentifierBytes/2+1),
		},
		{
			name:       "leading NUL",
			identifier: "\x00name",
		},
		{
			name:       "embedded NUL",
			identifier: "na\x00me",
		},
		{
			name:       "trailing NUL",
			identifier: "name\x00",
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			require.Equal(t, test.valid, ValidIdentifierName(test.identifier))
		})
	}
}
