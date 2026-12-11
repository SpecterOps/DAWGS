package pgsql

import "strings"

const (
	// MaxIdentifierBytes is PostgreSQL's standard identifier width before truncation.
	MaxIdentifierBytes = 63

	// identifierNull marks the only byte forbidden in a decoded quoted identifier.
	identifierNull = '\x00'
)

// ValidIdentifierName accepts nonempty decoded names up to MaxIdentifierBytes
// without NUL bytes. Length is measured in bytes; other bytes are unrestricted
// because consumers quote the name. It performs no trimming or escape decoding.
func ValidIdentifierName(name string) bool {
	return len(name) > 0 && len(name) <= MaxIdentifierBytes && !strings.ContainsRune(name, identifierNull)
}
