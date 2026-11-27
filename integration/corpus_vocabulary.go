//go:build manual_integration

package integration

const (
	// assertionNonEmpty requires at least one returned row.
	assertionNonEmpty = "non_empty"

	// assertionEmpty requires a result with no rows.
	assertionEmpty = "empty"

	// assertionNoError accepts any result that drains successfully.
	assertionNoError = "no_error"

	// assertionQueryError requires query execution or consumption to fail.
	assertionQueryError = "query_error"

	// assertionKeys compares the ordered projection names on each row.
	assertionKeys = "keys"

	// assertionRowCount selects exact row-count assertions and comparisons.
	assertionRowCount = "row_count"

	// assertionAtLeastInt sets the lower bound for a scalar integer result.
	assertionAtLeastInt = "at_least_int"

	// assertionExactInt requires an exact scalar integer result.
	assertionExactInt = "exact_int"

	// assertionScalarValues compares the multiset of first-column scalar values.
	assertionScalarValues = "scalar_values"

	// assertionOrderedScalarValues compares first-column scalar values in result order.
	assertionOrderedScalarValues = "ordered_scalar_values"

	// assertionOrderedColumnValues compares named scalar projections alongside entity columns.
	assertionOrderedColumnValues = "ordered_column_values"

	// assertionRowValues compares complete scalar rows as a multiset.
	assertionRowValues = "row_values"

	// assertionOrderedRowValues compares complete scalar rows in result order.
	assertionOrderedRowValues = "ordered_row_values"

	// assertionContainsNodeWithProp requires a node with one expected string property.
	assertionContainsNodeWithProp = "contains_node_with_prop"

	// assertionContainsNodeWithProps requires a node matching an expected property subset.
	assertionContainsNodeWithProps = "contains_node_with_props"

	// assertionContainsEdge requires a relationship matching expected identity and properties.
	assertionContainsEdge = "contains_edge"

	// assertionNodeIDs compares fixture node IDs with duplicate multiplicity.
	assertionNodeIDs = "node_ids"

	// assertionNodeIDSet compares distinct fixture node IDs.
	assertionNodeIDSet = "node_id_set"

	// assertionNodeRecords compares complete node identity, kinds and properties.
	assertionNodeRecords = "node_records"

	// assertionRelationshipTriples compares relationship endpoints and kinds.
	assertionRelationshipTriples = "relationship_triples"

	// assertionRelationshipRecords compares relationship identity and property records.
	assertionRelationshipRecords = "relationship_records"

	// assertionOrderedNodeIDs compares fixture node IDs in result order.
	assertionOrderedNodeIDs = "ordered_node_ids"

	// assertionNodeListIDs compares ordered fixture IDs within returned node lists.
	assertionNodeListIDs = "node_list_ids"

	// assertionPathNodeIDs compares ordered node identities within each path.
	assertionPathNodeIDs = "path_node_ids"

	// assertionPathLengths compares path relationship counts.
	assertionPathLengths = "path_lengths"

	// assertionPathEdgeKinds compares the ordered relationship kinds within each path.
	assertionPathEdgeKinds = "path_edge_kinds"

	// assertionPathRelationshipRecords compares ordered relationship records within each path.
	assertionPathRelationshipRecords = "path_relationship_records"

	// assertionRelationshipListKinds compares relationship kinds within returned lists.
	assertionRelationshipListKinds = "relationship_list_kinds"

	// corpusDefaultDirectory is the fixture root used by ordinary integration tests.
	corpusDefaultDirectory = "testdata"

	// corpusCasesDirectory contains the shared fixture-backed case documents.
	corpusCasesDirectory = "cases"

	// corpusTemplatesDirectory contains shared template and metamorphic families.
	corpusTemplatesDirectory = "templates"

	// corpusJSONExtension identifies corpus documents and dataset fixtures.
	corpusJSONExtension = ".json"

	// corpusDefaultDataset supplies the dataset when a case document omits its name.
	corpusDefaultDataset = "base"

	// corpusTemplateOpen starts a named template substitution.
	corpusTemplateOpen = "{{"

	// corpusTemplateClose ends a named template substitution.
	corpusTemplateClose = "}}"

	// corpusComponentSeparator separates columns and record components in comparison signatures.
	corpusComponentSeparator = "\x00"

	// corpusPropertySeparator separates entries in a canonical property map.
	corpusPropertySeparator = "\x01"

	// corpusRelationshipSeparator separates relationship records within a canonical path.
	corpusRelationshipSeparator = "\x02"

	// corpusPathSeparator separates ordered fixture node IDs in path signatures.
	corpusPathSeparator = "->"

	// corpusListSeparator separates kind names and comparison modes in canonical lists.
	corpusListSeparator = ","

	// corpusPropertyAssignment separates a property name from its canonical value.
	corpusPropertyAssignment = "="

	// corpusNullSignature represents a null scalar during backend comparisons.
	corpusNullSignature = "null:"

	// corpusNumberSignatureFormat normalizes scalar numeric representations across backends.
	corpusNumberSignatureFormat = "number:%g"

	// corpusStringSignaturePrefix distinguishes string scalars from numeric and JSON values.
	corpusStringSignaturePrefix = "string:"

	// corpusBooleanSignatureFormat encodes boolean scalar comparisons.
	corpusBooleanSignatureFormat = "bool:%t"

	// corpusJSONSignatureFormat encodes other JSON-marshallable comparison values.
	corpusJSONSignatureFormat = "json:%s"

	// corpusFallbackSignatureFormat retains the concrete type of values without JSON encoding.
	corpusFallbackSignatureFormat = "%T:%v"

	// corpusJSONPattern selects JSON corpus documents in a fixture directory.
	corpusJSONPattern = "*" + corpusJSONExtension

	// corpusMinimumMetamorphicQueries requires a baseline and at least one comparison.
	corpusMinimumMetamorphicQueries = 2
)
