package integration

import (
	"bytes"
	"encoding/json"
)

// edgeExpectation describes the stable identity, kind, and optional properties required of a relationship result.
type edgeExpectation struct {
	// Start is the expected fixture ID of the relationship's start node.
	Start string `json:"start,omitempty"`

	// End is the expected fixture ID of the relationship's end node.
	End string `json:"end,omitempty"`

	// Kind is the expected relationship kind.
	Kind string `json:"kind,omitempty"`

	// Props contains the expected relationship property subset.
	Props map[string]any `json:"props,omitempty"`
}

// nodeExpectation describes the stable identity, kinds, and optional properties required of a node result.
type nodeExpectation struct {
	// ID is the expected fixture node identifier.
	ID string `json:"id"`

	// Kinds contains the expected node kinds independent of order.
	Kinds []string `json:"kinds,omitempty"`

	// Props contains the expected node property subset.
	Props map[string]any `json:"props,omitempty"`
}

// UnmarshalJSON rejects misspelled record fields instead of losing assertions.
func (s *nodeExpectation) UnmarshalJSON(raw []byte) error {
	type record nodeExpectation
	return decodeRecordExpectation(raw, (*record)(s))
}

// UnmarshalJSON rejects misspelled relationship assertion fields.
func (s *edgeExpectation) UnmarshalJSON(raw []byte) error {
	type record edgeExpectation
	return decodeRecordExpectation(raw, (*record)(s))
}

// decodeRecordExpectation rejects unknown fields in a corpus record assertion.
func decodeRecordExpectation(raw []byte, target any) error {
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	decoder.UseNumber()
	return decoder.Decode(target)
}
