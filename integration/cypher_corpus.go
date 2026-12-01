// Copyright 2026 Specter Ops, Inc.
//
// Licensed under the Apache License, Version 2.0
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
//
// SPDX-License-Identifier: Apache-2.0

//go:build manual_integration

package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"math"
	"math/big"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"testing"

	"github.com/specterops/dawgs/graph"
	"github.com/specterops/dawgs/opengraph"
	"github.com/specterops/dawgs/testutil"
)

// caseFile represents one JSON test case file.
type caseFile struct {
	// Dataset selects the fixture dataset loaded before executing Cases.
	Dataset string `json:"dataset"`

	// Cases contains the queries and assertions decoded from this file.
	Cases []testCase `json:"cases"`
}

// testCase is a single test: a Cypher query and an assertion on its result.
// Cases with a "fixture" field run in a write transaction that rolls back,
// so the inline data doesn't persist.
type testCase struct {
	// Name identifies the case in test output.
	Name string `json:"name"`

	// Cypher is the statement executed by the case.
	Cypher string `json:"cypher"`

	// Params contains literal and generated query parameters.
	Params testutil.Params `json:"params,omitempty"`

	// NodeParams maps parameter names to fixture node identifiers.
	NodeParams map[string]string `json:"node_params,omitempty"`

	// NodeListParams maps parameter names to lists of fixture node identifiers.
	NodeListParams map[string][]string `json:"node_list_params,omitempty"`

	// Assert encodes the expected primary result assertion.
	Assert json.RawMessage `json:"assert"`

	// PostAssertions contains state checks executed after the primary result drains.
	PostAssertions []stateAssertion `json:"post_assertions,omitempty"`

	// Fixture optionally supplies inline graph data loaded in a rollback transaction.
	Fixture *opengraph.Graph `json:"fixture,omitempty"`
}

// stateAssertion runs after the primary query has been fully drained. It is
// executed in the same transaction and against the same fixture ID map.
type stateAssertion struct {
	// Name optionally identifies the assertion in diagnostics.
	Name string `json:"name,omitempty"`

	// Cypher is the state-inspection query executed after the primary query.
	Cypher string `json:"cypher"`

	// Params contains parameters for the state-inspection query.
	Params testutil.Params `json:"params,omitempty"`

	// Assert encodes the expected state-inspection result.
	Assert json.RawMessage `json:"assert"`
}

// RunCypherCases executes the shared corpus with caller-supplied database construction.
// directory names the common testdata root; assertions and fixtures remain backend-equivalent.
func RunCypherCases(t *testing.T, directory string, options Options) {
	t.Helper()

	var (
		sessionOptions = options
		files, err     = filepath.Glob(filepath.Join(directory, corpusCasesDirectory, corpusJSONPattern))
	)
	if err != nil {
		t.Fatalf("failed to glob case files: %v", err)
	}
	if len(files) == 0 {
		t.Fatal("no case files found in testdata/cases/")
	}

	// datasetCaseGroup collects case files that share one fixture dataset.
	type datasetCaseGroup struct {
		// dataset names the fixture dataset shared by files.
		dataset string

		// files contains the parsed case documents for this dataset.
		files []caseFile
	}
	var (
		groups = map[string]*datasetCaseGroup{}

		datasetNames []string
	)

	for _, path := range files {
		raw, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("failed to read %s: %v", path, err)
		}

		var caseDocument caseFile
		if err := json.Unmarshal(raw, &caseDocument); err != nil {
			t.Fatalf("failed to decode %s: %v", path, err)
		}

		datasetName := caseDocument.Dataset
		if datasetName == "" {
			datasetName = corpusDefaultDataset
		}

		if groups[datasetName] == nil {
			groups[datasetName] = &datasetCaseGroup{
				dataset: datasetName,
			}
			datasetNames = append(datasetNames, datasetName)
		}
		groups[datasetName].files = append(groups[datasetName].files, caseDocument)
	}

	sessionOptions.CleanupMode = CleanupGraph
	sessionOptions.Datasets = datasetNames
	if sessionOptions.DatasetPath == nil {
		sessionOptions.DatasetPath = func(name string) string { return filepath.Join(directory, name+corpusJSONExtension) }
	}

	var (
		session = Open(t, sessionOptions)
		db, ctx = session.DB, session.Ctx
	)

	for _, datasetGroup := range groups {
		ClearGraph(t, db, ctx)
		datasetIDMap := session.LoadDataset(t, sessionOptions.DatasetPath(datasetGroup.dataset))

		for _, caseDocument := range datasetGroup.files {
			for _, caseDefinition := range caseDocument.Cases {
				t.Run(caseDefinition.Name, func(t *testing.T) {
					defer func() {
						if recoveredPanic := recover(); recoveredPanic != nil {
							t.Fatalf("panic: %v", recoveredPanic)
						}
					}()

					check := parseAssertion(t, caseDefinition.Assert)

					if caseDefinition.Fixture != nil {
						runWithFixture(t, ctx, db, caseDefinition, check)
					} else {
						runReadOnly(t, ctx, db, datasetIDMap, caseDefinition, check)
					}
				})
			}
		}
	}
}

// parseAssertion converts a JSON assertion value into a function that checks
// a query result. Supports:
//
//	"non_empty"                           — at least one row
//	"empty"                               — zero rows
//	"no_error"                            — drains result, checks no error
//	"query_error"                         — drains result, expects an error
//	{"keys": ["a", "b"]}                  — every returned row has exactly these result keys, preserving order
//	{"row_count": N}                      — exactly N rows
//	{"at_least_int": N}                   — first scalar >= N
//	{"exact_int": N}                      — first scalar == N
//	{"scalar_values": [V...]}             — exact multiset of first scalar values, order-independent
//	{"ordered_scalar_values": [V...]}     — exact first scalar values, preserving row order
//	{"row_values": [[V...]]}              — exact multiset of scalar row values, order-independent
//	{"ordered_row_values": [[V...]]}      — exact scalar row values, preserving row order
//	{"contains_node_with_prop": [K, V]}   — some row has a node with property K=V
//	{"contains_node_with_props": {K: V}}  — some row has a node with all listed properties
//	{"contains_edge": {start,end,kind,props}} — some row/path has a relationship matching all listed fields
//	{"node_ids": ["a", "b"]}              — exact multiset of returned fixture node IDs, order-independent
//	{"node_id_set": ["a", "b"]}           — exact set of returned fixture node IDs, order-independent
//	{"node_records": [{id,kinds,props}]}     — exact returned nodes, including kinds and properties
//	{"relationship_triples": [{start,end,kind}]} — exact returned relationship triples
//	{"relationship_records": [{start,end,kind,props}]} — exact returned relationships and properties
//	{"ordered_node_ids": ["a", "b"]}      — first returned node ID per row, preserving row order
//	{"node_list_ids": [["a", "b"]]}       — exact multiset of returned node-list ID sequences
//	{"path_node_ids": [["a", "b"]]}       — exact multiset of returned path node ID sequences
//	{"path_lengths": [N...]}              — exact multiset of returned path edge counts
//	{"path_edge_kinds": [["K"...]]}       — exact multiset of returned path edge kind sequences
//	{"path_relationship_records": [[{start,end,kind,props}...]]} — exact ordered relationships for every returned path
//	{"relationship_list_kinds": [["K"...]]} — exact multiset of returned relationship-list kind sequences
//
// ordered_column_values maps column names to exact scalar values in row order.
// Object assertions may combine multiple keys; every assertion must pass.
func parseAssertion(t *testing.T, raw json.RawMessage) caseAssertion {
	t.Helper()

	// Try as a simple string first.
	var assertionName string
	if err := json.Unmarshal(raw, &assertionName); err == nil {
		switch assertionName {
		case assertionNonEmpty:
			return caseAssertion{
				check: assertNonEmpty,
			}
		case assertionEmpty:
			return caseAssertion{
				check: assertEmpty,
			}
		case assertionNoError:
			return caseAssertion{
				check: assertNoError,
			}
		case assertionQueryError:
			return caseAssertion{
				expectQueryError: true,
			}
		default:
			t.Fatalf("unknown string assertion: %q", assertionName)
		}
	}

	// Otherwise it's an object with one or more assertions.
	var encodedAssertions map[string]json.RawMessage
	if err := json.Unmarshal(raw, &encodedAssertions); err != nil {
		t.Fatalf("failed to parse assertion: %v", err)
	}

	var assertions []resultAssertion

	for key, encodedExpected := range encodedAssertions {
		switch key {
		case assertionKeys:
			assertions = append(assertions, assertKeys(decodeAssertionValue[[]string](t, key, encodedExpected)))

		case assertionRowCount:
			assertions = append(assertions, assertRowCount(decodeAssertionValue[int](t, key, encodedExpected)))

		case assertionAtLeastInt:
			assertions = append(assertions, assertAtLeastInt64(decodeAssertionValue[int64](t, key, encodedExpected)))

		case assertionExactInt:
			assertions = append(assertions, assertExactInt64(decodeAssertionValue[int64](t, key, encodedExpected)))

		case assertionScalarValues:
			assertions = append(assertions, assertScalarValues(decodeAssertionValue[[]any](t, key, encodedExpected), false))

		case assertionOrderedScalarValues:
			assertions = append(assertions, assertScalarValues(decodeAssertionValue[[]any](t, key, encodedExpected), true))

		case assertionOrderedColumnValues:
			assertions = append(assertions, assertOrderedColumnValues(decodeAssertionValue[map[string][]any](t, key, encodedExpected)))

		case assertionRowValues:
			assertions = append(assertions, assertRowValues(decodeAssertionValue[[][]any](t, key, encodedExpected), false))

		case assertionOrderedRowValues:
			assertions = append(assertions, assertRowValues(decodeAssertionValue[[][]any](t, key, encodedExpected), true))

		case assertionContainsNodeWithProp:
			pair := decodeAssertionValue[[2]string](t, key, encodedExpected)
			assertions = append(assertions, assertContainsNodeWithProp(pair[0], pair[1]))

		case assertionContainsNodeWithProps:
			assertions = append(assertions, assertContainsNodeWithProps(decodeAssertionValue[map[string]any](t, key, encodedExpected)))

		case assertionContainsEdge:
			assertions = append(assertions, assertContainsEdge(decodeAssertionValue[edgeExpectation](t, key, encodedExpected)))

		case assertionNodeIDs:
			assertions = append(assertions, assertNodeIDs(decodeAssertionValue[[]string](t, key, encodedExpected), false))

		case assertionNodeIDSet:
			assertions = append(assertions, assertNodeIDs(decodeAssertionValue[[]string](t, key, encodedExpected), true))

		case assertionNodeRecords:
			assertions = append(assertions, assertNodeRecords(decodeAssertionValue[[]nodeExpectation](t, key, encodedExpected)))

		case assertionRelationshipTriples:
			assertions = append(assertions, assertRelationshipRecords(decodeAssertionValue[[]edgeExpectation](t, key, encodedExpected), false))

		case assertionRelationshipRecords:
			assertions = append(assertions, assertRelationshipRecords(decodeAssertionValue[[]edgeExpectation](t, key, encodedExpected), true))

		case assertionOrderedNodeIDs:
			assertions = append(assertions, assertOrderedNodeIDs(decodeAssertionValue[[]string](t, key, encodedExpected)))

		case assertionNodeListIDs:
			assertions = append(assertions, assertNodeListIDs(decodeAssertionValue[[][]string](t, key, encodedExpected)))

		case assertionPathNodeIDs:
			assertions = append(assertions, assertPathNodeIDs(decodeAssertionValue[[][]string](t, key, encodedExpected)))

		case assertionPathLengths:
			assertions = append(assertions, assertPathLengths(decodeAssertionValue[[]int](t, key, encodedExpected)))

		case assertionPathEdgeKinds:
			assertions = append(assertions, assertPathEdgeKinds(decodeAssertionValue[[][]string](t, key, encodedExpected)))

		case assertionPathRelationshipRecords:
			assertions = append(assertions, assertPathRelationshipRecords(decodeAssertionValue[[][]edgeExpectation](t, key, encodedExpected)))

		case assertionRelationshipListKinds:
			assertions = append(assertions, assertRelationshipListKinds(decodeAssertionValue[[][]string](t, key, encodedExpected)))

		default:
			t.Fatalf("unknown assertion key: %q", key)
		}
	}

	if len(assertions) == 0 {
		t.Fatal("empty assertion object")
	}

	return caseAssertion{
		check: func(t *testing.T, result queryResult, ctx assertionContext) {
			t.Helper()

			for _, assertion := range assertions {
				assertion(t, result, ctx)
			}
		},
	}
}

// runReadOnly executes a test case against the pre-loaded dataset.
func runReadOnly(t *testing.T, ctx context.Context, db graph.Database, idMap opengraph.IDMap, tc testCase, assertion caseAssertion) {
	t.Helper()

	var (
		queryErrorObserved = false
		params             = resolveFixtureParams(t, tc.Params, tc.NodeParams, tc.NodeListParams, idMap)
		err                = db.ReadTransaction(ctx, func(tx graph.Transaction) error {
			result := tx.Query(tc.Cypher, params)
			defer result.Close()

			assertion.checkResult(t, result, newAssertionContext(idMap))
			if assertion.expectQueryError {
				queryErrorObserved = true
			}

			return nil
		})
	)

	if err != nil {
		if assertion.expectQueryError && queryErrorObserved {
			return
		}

		t.Fatalf("transaction failed: %v", err)
	}
}

// runWithFixture creates inline fixture data in a write transaction, runs the
// query, checks the assertion, then rolls back so the data doesn't persist.
func runWithFixture(t *testing.T, ctx context.Context, db graph.Database, tc testCase, assertion caseAssertion) {
	t.Helper()

	var (
		queryErrorObserved = false
		session            = &Session{
			DB:  db,
			Ctx: ctx,
		}
		err = session.WithRollbackFixture(t, tc.Fixture, true, func(tx graph.Transaction, idMap opengraph.IDMap) error {
			var (
				params = resolveFixtureParams(t, tc.Params, tc.NodeParams, tc.NodeListParams, idMap)
				result = tx.Query(tc.Cypher, params)
			)
			assertion.checkResult(t, result, newAssertionContext(idMap))
			result.Close()
			if assertion.expectQueryError {
				queryErrorObserved = true
				return nil
			}

			return runStateAssertions(t, tx, idMap, tc.PostAssertions)
		})
	)

	if assertion.expectQueryError && queryErrorObserved && err != nil {
		return
	}

	if err != nil {
		t.Fatalf("unexpected transaction error: %v", err)
	}
}

// resolveFixtureParams copies literal parameters and replaces fixture node
// references with their backend database IDs.
func resolveFixtureParams(
	t *testing.T,
	params map[string]any,
	nodeParams map[string]string,
	nodeListParams map[string][]string,
	idMap opengraph.IDMap,
) map[string]any {
	t.Helper()

	resolved := make(map[string]any, len(params)+len(nodeParams)+len(nodeListParams))

	for name, value := range params {
		resolved[name] = value
	}

	for paramName, fixtureID := range nodeParams {
		id, found := idMap[fixtureID]
		if !found {
			t.Fatalf("node parameter %q references unknown fixture ID %q", paramName, fixtureID)
		}
		resolved[paramName] = id.Int64()
	}

	for paramName, fixtureIDs := range nodeListParams {
		ids := make([]int64, len(fixtureIDs))

		for idx, fixtureID := range fixtureIDs {
			id, found := idMap[fixtureID]
			if !found {
				t.Fatalf("node list parameter %q references unknown fixture ID %q", paramName, fixtureID)
			}
			ids[idx] = id.Int64()
		}

		resolved[paramName] = ids
	}

	if len(resolved) == 0 {
		return nil
	}

	return resolved
}

// runStateAssertions executes and checks each postcondition query in the
// fixture's transaction.
func runStateAssertions(t *testing.T, tx graph.Transaction, idMap opengraph.IDMap, assertions []stateAssertion) error {
	t.Helper()

	for idx, spec := range assertions {
		name := spec.Name
		if name == "" {
			name = fmt.Sprintf("post assertion %d", idx+1)
		}
		if spec.Cypher == "" {
			t.Fatalf("%s has no Cypher query", name)
		}

		check := parseAssertion(t, spec.Assert)
		if check.expectQueryError {
			t.Fatalf("%s may not expect a query error", name)
		}

		result := tx.Query(spec.Cypher, spec.Params)
		check.checkResult(t, result, newAssertionContext(idMap))
		result.Close()
	}

	return nil
}

// --- Assertion implementations ---

// caseAssertion selects either a normalized result check or an expected query-error check.
type caseAssertion struct {
	// check validates a successfully drained result.
	check resultAssertion

	// expectQueryError selects the error path instead of invoking check.
	expectQueryError bool
}

// resultAssertion validates a normalized query result using fixture-aware identity mapping.
type resultAssertion func(*testing.T, queryResult, assertionContext)

// checkResult dispatches to the expected error path or the configured successful-result assertion.
func (s caseAssertion) checkResult(t *testing.T, result graph.Result, ctx assertionContext) {
	t.Helper()

	if s.expectQueryError {
		assertQueryError(t, result)
		return
	}

	if s.check == nil {
		t.Fatal("assertion has no result check")
	}

	s.check(t, collectResult(t, result), ctx)
}

// assertionContext translates backend database IDs back to stable fixture identifiers.
type assertionContext struct {
	// fixtureIDByID maps database node IDs to their source fixture IDs.
	fixtureIDByID map[graph.ID]string
}

// newAssertionContext reverses a fixture ID map for result assertions.
func newAssertionContext(idMap opengraph.IDMap) assertionContext {
	ctx := assertionContext{
		fixtureIDByID: make(map[graph.ID]string, len(idMap)),
	}

	for fixtureID, dbID := range idMap {
		ctx.fixtureIDByID[dbID] = fixtureID
	}

	return ctx
}

// fixtureID returns the stable fixture identifier for dbID and fails the current test if it is unknown.
func (s assertionContext) fixtureID(t *testing.T, dbID graph.ID) string {
	t.Helper()

	if fixtureID, found := s.fixtureIDByID[dbID]; found {
		return fixtureID
	}

	t.Fatalf("database node ID %d was not found in the assertion fixture ID map", dbID)
	return ""
}

// resultRow is an owned snapshot of one backend result row and its column names.
type resultRow struct {
	// keys contains the row's projected column names.
	keys []string

	// values contains an owned copy of the row's projected values.
	values []any
}

// queryResult contains drained rows and the backend mapper needed to decode graph values.
type queryResult struct {
	// rows contains every drained row in result order.
	rows []resultRow

	// mapper converts backend-specific values to graph-native representations.
	mapper graph.ValueMapper
}

// collectResult drains a backend result into owned rows and retains its value
// mapper for graph-value assertions.
func collectResult(t *testing.T, result graph.Result) queryResult {
	t.Helper()

	collected := queryResult{
		mapper: result.Mapper(),
	}

	for result.Next() {
		collected.rows = append(collected.rows, resultRow{
			keys:   append([]string(nil), result.Keys()...),
			values: append([]any(nil), result.Values()...),
		})
	}

	if err := result.Error(); err != nil {
		t.Fatalf("query error: %v", err)
	}

	return collected
}

// assertQueryError drains result and requires the backend to report an execution error.
func assertQueryError(t *testing.T, result graph.Result) {
	t.Helper()

	for result.Next() {
	}

	if err := result.Error(); err == nil {
		t.Fatal("expected query error but query completed successfully")
	}
}

// decodeAssertionValue decodes assertion JSON into T and fails the current test with the assertion key on error.
func decodeAssertionValue[T any](t *testing.T, key string, raw json.RawMessage) T {
	t.Helper()

	var value T
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	if err := decoder.Decode(&value); err != nil {
		t.Fatalf("failed to decode assertion %q: %v", key, err)
	}

	return value
}

// assertNonEmpty requires at least one result row.
func assertNonEmpty(t *testing.T, result queryResult, _ assertionContext) {
	t.Helper()
	if len(result.rows) == 0 {
		t.Fatal("expected non-empty result set")
	}
}

// assertEmpty requires a result set with no rows.
func assertEmpty(t *testing.T, result queryResult, _ assertionContext) {
	t.Helper()
	if len(result.rows) > 0 {
		t.Fatalf("expected empty result set but got %d rows", len(result.rows))
	}
}

// assertNoError accepts any successfully collected result without imposing a row-shape assertion.
func assertNoError(t *testing.T, _ queryResult, _ assertionContext) {
	t.Helper()
}

// assertKeys requires every result row to expose exactly the expected projection keys in order.
func assertKeys(expected []string) resultAssertion {
	return func(t *testing.T, result queryResult, _ assertionContext) {
		t.Helper()

		if len(result.rows) == 0 {
			t.Fatal("key assertion expected at least one row")
		}

		want := strings.Join(expected, corpusComponentSeparator)

		for rowIdx, row := range result.rows {
			if got := strings.Join(row.keys, corpusComponentSeparator); got != want {
				t.Fatalf("row %d keys mismatch:\n  got:  %v\n  want: %v", rowIdx, row.keys, expected)
			}
		}
	}
}

// assertRowCount requires exactly n result rows.
func assertRowCount(n int) resultAssertion {
	return func(t *testing.T, result queryResult, _ assertionContext) {
		t.Helper()
		if count := len(result.rows); count != n {
			t.Fatalf("row count: got %d, want %d", count, n)
		}
	}
}

// assertAtLeastInt64 requires the first scalar result to be an integer no smaller than min.
func assertAtLeastInt64(minDepth int64) resultAssertion {
	return func(t *testing.T, result queryResult, _ assertionContext) {
		t.Helper()
		if len(result.rows) == 0 {
			t.Fatal("no rows returned")
		}

		val, ok := asInt64(firstScalarValue(t, result))
		if !ok {
			value := firstScalarValue(t, result)
			t.Fatalf("expected integer, got %T: %v", value, value)
		}
		if val < minDepth {
			t.Fatalf("got %d, want >= %d", val, minDepth)
		}
	}
}

// assertExactInt64 requires one row whose first scalar is exactly expected.
func assertExactInt64(expected int64) resultAssertion {
	return func(t *testing.T, result queryResult, _ assertionContext) {
		t.Helper()
		if len(result.rows) != 1 {
			t.Fatalf("exact integer assertion expected one row, got %d", len(result.rows))
		}

		val, ok := asInt64(firstScalarValue(t, result))
		if !ok {
			value := firstScalarValue(t, result)
			t.Fatalf("expected integer, got %T: %v", value, value)
		}
		if val != expected {
			t.Fatalf("got %d, want %d", val, expected)
		}
	}
}

// assertScalarValues compares each row's first scalar with expected, optionally preserving row order.
func assertScalarValues(expected []any, ordered bool) resultAssertion {
	return func(t *testing.T, result queryResult, _ assertionContext) {
		t.Helper()

		got := make([]string, 0, len(result.rows))

		for rowIdx, row := range result.rows {
			if len(row.values) == 0 {
				t.Fatalf("row %d has no values", rowIdx)
			}

			got = append(got, scalarSignature(row.values[0]))
		}

		want := make([]string, len(expected))

		for idx, expectedValue := range expected {
			want[idx] = scalarSignature(expectedValue)
		}

		if ordered {
			if strings.Join(got, corpusComponentSeparator) != strings.Join(want, corpusComponentSeparator) {
				t.Fatalf("ordered scalar values mismatch:\n  got:  %v\n  want: %v", got, want)
			}
		} else {
			assertStringMultiset(t, got, want, "scalar values")
		}
	}
}

// assertOrderedColumnValues checks scalar columns alongside entity projections.
func assertOrderedColumnValues(expected map[string][]any) resultAssertion {
	return func(t *testing.T, result queryResult, ctx assertionContext) {
		t.Helper()
		for key, values := range expected {
			column := queryResult{}

			for rowIdx, row := range result.rows {
				index := -1

				for idx, rowKey := range row.keys {
					if rowKey == key {
						index = idx
						break
					}
				}

				if index < 0 || index >= len(row.values) {
					t.Fatalf("row %d has no column %q", rowIdx, key)
				}
				column.rows = append(column.rows, resultRow{
					values: []any{row.values[index]},
				})
			}

			assertScalarValues(values, true)(t, column, ctx)
		}
	}
}

// assertRowValues compares complete scalar rows with expected, optionally preserving row order.
func assertRowValues(expected [][]any, ordered bool) resultAssertion {
	return func(t *testing.T, result queryResult, _ assertionContext) {
		t.Helper()

		got := make([]string, 0, len(result.rows))

		for _, row := range result.rows {
			got = append(got, rowScalarSignature(row.values))
		}

		want := make([]string, len(expected))

		for idx, expectedRow := range expected {
			want[idx] = rowScalarSignature(expectedRow)
		}

		if ordered {
			if strings.Join(got, corpusComponentSeparator) != strings.Join(want, corpusComponentSeparator) {
				t.Fatalf("ordered row values mismatch:\n  got:  %v\n  want: %v", got, want)
			}
		} else {
			assertStringMultiset(t, got, want, "row values")
		}
	}
}

// firstScalarValue returns the first projected value and fails for an empty
// result or row.
func firstScalarValue(t *testing.T, result queryResult) any {
	t.Helper()

	if len(result.rows) == 0 {
		t.Fatal("no rows returned")
	}

	if len(result.rows[0].values) == 0 {
		t.Fatal("first row has no values")
	}

	return result.rows[0].values[0]
}

// asInt64 converts supported integer representations to int64 without accepting non-integral values.
func asInt64(value any) (int64, bool) {
	switch typedValue := value.(type) {
	case int:
		return int64(typedValue), true
	case int8:
		return int64(typedValue), true
	case int16:
		return int64(typedValue), true
	case int32:
		return int64(typedValue), true
	case int64:
		return typedValue, true
	case uint:
		if uint64(typedValue) <= math.MaxInt64 {
			return int64(typedValue), true
		}
	case uint8:
		return int64(typedValue), true
	case uint16:
		return int64(typedValue), true
	case uint32:
		return int64(typedValue), true
	case uint64:
		if typedValue <= math.MaxInt64 {
			return int64(typedValue), true
		}
	case float32:
		return asInt64(float64(typedValue))
	case float64:
		if typedValue >= -0x1p63 && typedValue < 0x1p63 && math.Trunc(typedValue) == typedValue {
			return int64(typedValue), true
		}
	}

	return 0, false
}

// rowScalarSignature joins deterministic scalar signatures for one projected row.
func rowScalarSignature(values []any) string {
	parts := make([]string, len(values))

	for idx, value := range values {
		parts[idx] = scalarSignature(value)
	}

	encoded, err := json.Marshal(parts)
	if err != nil {
		return strings.Join(parts, corpusComponentSeparator)
	}

	return string(encoded)
}

// scalarSignature canonicalizes nil, numeric, string, boolean, and JSON-backed
// values for backend-independent comparisons.
func scalarSignature(value any) string {
	switch typedValue := value.(type) {
	case nil:
		return corpusNullSignature
	case string:
		return corpusStringSignaturePrefix + typedValue
	case bool:
		return fmt.Sprintf(corpusBooleanSignatureFormat, typedValue)
	case float32:
		return corpusNumberSignaturePrefix + canonicalFloat(float64(typedValue), 32)
	case float64:
		return corpusNumberSignaturePrefix + canonicalFloat(typedValue, 64)
	default:
		if encoded, err := json.Marshal(typedValue); err == nil {
			return jsonValueSignature(encoded)
		}

		return fmt.Sprintf(corpusFallbackSignatureFormat, typedValue, typedValue)
	}
}

// jsonValueSignature keeps JSON integers exact and normalizes numbers in arrays and objects.
func jsonValueSignature(encoded []byte) string {
	decoder := json.NewDecoder(bytes.NewReader(encoded))
	decoder.UseNumber()

	var decoded any
	if err := decoder.Decode(&decoded); err == nil {
		switch value := decoded.(type) {
		case json.Number:
			return corpusNumberSignaturePrefix + canonicalDecimal(value.String())
		case []any, map[string]any:
			if normalized, err := json.Marshal(normalizeJSONDecimals(value)); err == nil {
				encoded = normalized
			}
		}
	}
	return fmt.Sprintf(corpusJSONSignatureFormat, encoded)
}

// normalizeJSONDecimals rewrites numeric tokens in the decoder's owned JSON value.
func normalizeJSONDecimals(value any) any {
	switch typed := value.(type) {
	case json.Number:
		return json.Number(canonicalDecimal(typed.String()))
	case []any:
		for index, item := range typed {
			typed[index] = normalizeJSONDecimals(item)
		}
	case map[string]any:
		for key, item := range typed {
			typed[key] = normalizeJSONDecimals(item)
		}
	}
	return value
}

// canonicalFloat retains exact integral floats and uses their round-trip decimal
// representation for fractional values.
func canonicalFloat(value float64, bits int) string {
	if math.Trunc(value) == value {
		return canonicalDecimal(strconv.FormatFloat(value, 'f', 0, bits))
	}
	return canonicalDecimal(strconv.FormatFloat(value, 'g', -1, bits))
}

// canonicalDecimal compares equivalent decimal encodings without rounding through float64.
func canonicalDecimal(number string) string {
	value, ok := new(big.Rat).SetString(number)
	if !ok {
		return number
	}
	precision, _ := value.FloatPrec()
	return value.FloatString(precision)
}

// assertContainsNodeWithProp requires any returned node to contain key with the expected string value.
func assertContainsNodeWithProp(key, expected string) resultAssertion {
	return func(t *testing.T, result queryResult, _ assertionContext) {
		t.Helper()
		for _, row := range result.rows {
			for _, rawVal := range row.values {
				var node graph.Node
				if result.mapper.Map(rawVal, &node) {
					if s, err := node.Properties.Get(key).String(); err == nil && s == expected {
						return
					}
				}
			}
		}

		t.Fatalf("no row contains a node with %s = %q", key, expected)
	}
}

// assertContainsNodeWithProps requires any returned node to contain the expected property subset.
func assertContainsNodeWithProps(expected map[string]any) resultAssertion {
	return func(t *testing.T, result queryResult, _ assertionContext) {
		t.Helper()

		for _, row := range result.rows {
			for _, rawVal := range row.values {
				var node graph.Node
				if result.mapper.Map(rawVal, &node) && propertiesMatch(node.Properties, expected) {
					return
				}

				var path graph.Path
				if result.mapper.Map(rawVal, &path) {
					for _, pathNode := range path.Nodes {
						if pathNode != nil && propertiesMatch(pathNode.Properties, expected) {
							return
						}
					}
				}
			}
		}

		t.Fatalf("no row contains a node with properties %v", expected)
	}
}

// assertContainsEdge requires any returned relationship to match expected endpoints, kind, and properties.
func assertContainsEdge(expected edgeExpectation) resultAssertion {
	return func(t *testing.T, result queryResult, ctx assertionContext) {
		t.Helper()

		for _, relationship := range collectRelationships(t, result) {
			if relationshipMatches(t, relationship, expected, ctx) {
				return
			}
		}

		t.Fatalf("no row contains an edge matching %+v", expected)
	}
}

// assertNodeIDs compares collected fixture node IDs as a multiset, optionally deduplicating them first.
func assertNodeIDs(expected []string, unique bool) resultAssertion {
	return func(t *testing.T, result queryResult, ctx assertionContext) {
		t.Helper()

		got := collectNodeIDs(t, result, ctx, unique)
		assertStringMultiset(t, got, expected, "node IDs")
	}
}

// assertNodeRecords compares returned nodes with expected fixture IDs, kinds, and property subsets independent of order.
func assertNodeRecords(expected []nodeExpectation) resultAssertion {
	return func(t *testing.T, result queryResult, ctx assertionContext) {
		t.Helper()

		got := make([]string, 0, len(expected))

		for _, row := range result.rows {
			for _, rawValue := range row.values {
				var node graph.Node
				if result.mapper.Map(rawValue, &node) {
					got = append(got, nodeRecordSignature(t, node, ctx))
				}
			}
		}

		want := make([]string, len(expected))

		for idx, node := range expected {
			want[idx] = expectedNodeRecordSignature(node)
		}

		assertStringMultiset(t, got, want, "node records")
	}
}

// assertRelationshipRecords compares returned relationships with expected records, optionally including properties.
func assertRelationshipRecords(expected []edgeExpectation, includeProperties bool) resultAssertion {
	return func(t *testing.T, result queryResult, ctx assertionContext) {
		t.Helper()

		var (
			relationships = collectRelationships(t, result)
			got           = make([]string, len(relationships))
		)

		for idx, relationship := range relationships {
			got[idx] = relationshipRecordSignature(t, relationship, ctx, includeProperties)
		}

		want := make([]string, len(expected))

		for idx, relationship := range expected {
			want[idx] = expectedRelationshipRecordSignature(relationship, includeProperties)
		}

		assertStringMultiset(t, got, want, "relationship records")
	}
}

// assertPathRelationshipRecords compares the ordered relationship record sequence in each returned path.
func assertPathRelationshipRecords(expected [][]edgeExpectation) resultAssertion {
	return func(t *testing.T, result queryResult, ctx assertionContext) {
		t.Helper()

		var (
			paths = collectPaths(t, result)
			got   = make([]string, len(paths))
		)

		for idx, path := range paths {
			got[idx] = pathRelationshipRecordSignature(t, path, ctx)
		}

		want := make([]string, len(expected))

		for pathIdx, relationships := range expected {
			parts := make([]string, len(relationships))

			for relationshipIdx, relationship := range relationships {
				parts[relationshipIdx] = expectedRelationshipRecordSignature(relationship, true)
			}

			want[pathIdx] = strings.Join(parts, corpusRelationshipSeparator)
		}

		assertStringMultiset(t, got, want, "ordered path relationship records")
	}
}

// assertOrderedNodeIDs compares fixture node IDs in result-row order.
func assertOrderedNodeIDs(expected []string) resultAssertion {
	return func(t *testing.T, result queryResult, ctx assertionContext) {
		t.Helper()

		got := make([]string, 0, len(result.rows))

		for rowIdx, row := range result.rows {
			var found bool

			for _, rawVal := range row.values {
				var node graph.Node
				if result.mapper.Map(rawVal, &node) {
					got = append(got, ctx.fixtureID(t, node.ID))
					found = true
					break
				}
			}

			if !found {
				t.Fatalf("row %d did not contain a node value", rowIdx)
			}
		}

		if strings.Join(got, corpusComponentSeparator) != strings.Join(expected, corpusComponentSeparator) {
			t.Fatalf("ordered node IDs mismatch:\n  got:  %v\n  want: %v", got, expected)
		}
	}
}

// assertNodeListIDs compares each returned node-list projection by its ordered fixture IDs.
func assertNodeListIDs(expected [][]string) resultAssertion {
	return func(t *testing.T, result queryResult, ctx assertionContext) {
		t.Helper()

		got := make([]string, 0, len(result.rows))

		for _, row := range result.rows {
			for _, rawVal := range row.values {
				var nodes []*graph.Node
				if result.mapper.Map(rawVal, &nodes) {
					got = append(got, nodeListIDSignature(t, nodes, ctx))
				}
			}
		}

		want := make([]string, len(expected))

		for idx, nodeIDs := range expected {
			want[idx] = strings.Join(nodeIDs, corpusPathSeparator)
		}

		assertStringMultiset(t, got, want, "node-list ID sequences")
	}
}

// collectNodeIDs maps every returned node to a fixture ID, optionally removing
// duplicates while preserving first occurrence order.
func collectNodeIDs(t *testing.T, result queryResult, ctx assertionContext, unique bool) []string {
	t.Helper()

	var (
		ids  = make([]string, 0, len(result.rows))
		seen = map[string]bool{}
	)

	for _, row := range result.rows {
		for _, rawVal := range row.values {
			var node graph.Node
			if result.mapper.Map(rawVal, &node) {
				fixtureID := ctx.fixtureID(t, node.ID)
				if unique {
					if seen[fixtureID] {
						continue
					}
					seen[fixtureID] = true
				}

				ids = append(ids, fixtureID)
			}
		}
	}

	return ids
}

// nodeListIDSignature renders a node slice as an ordered fixture-ID sequence.
func nodeListIDSignature(t *testing.T, nodes []*graph.Node, ctx assertionContext) string {
	t.Helper()

	nodeIDs := make([]string, len(nodes))

	for idx, node := range nodes {
		if node == nil {
			t.Fatalf("node list contains nil node at index %d", idx)
		}

		nodeIDs[idx] = ctx.fixtureID(t, node.ID)
	}

	return strings.Join(nodeIDs, corpusPathSeparator)
}

// assertPathNodeIDs compares each returned path by its ordered fixture node IDs.
func assertPathNodeIDs(expected [][]string) resultAssertion {
	return func(t *testing.T, result queryResult, ctx assertionContext) {
		t.Helper()

		got := make([]string, 0, len(result.rows))

		for _, row := range result.rows {
			for _, rawVal := range row.values {
				var path graph.Path
				if result.mapper.Map(rawVal, &path) {
					got = append(got, pathNodeIDSignature(t, path, ctx))
				}
			}
		}

		want := make([]string, len(expected))

		for idx, pathNodeIDs := range expected {
			want[idx] = strings.Join(pathNodeIDs, corpusPathSeparator)
		}

		assertStringMultiset(t, got, want, "path node ID sequences")
	}
}

// assertPathLengths compares the relationship count of every returned path.
func assertPathLengths(expected []int) resultAssertion {
	return func(t *testing.T, result queryResult, _ assertionContext) {
		t.Helper()

		got := make([]string, 0, len(result.rows))

		for _, path := range collectPaths(t, result) {
			got = append(got, fmt.Sprintf("%d", len(path.Edges)))
		}

		want := make([]string, len(expected))

		for idx, expectedLength := range expected {
			want[idx] = fmt.Sprintf("%d", expectedLength)
		}

		assertStringMultiset(t, got, want, "path lengths")
	}
}

// assertPathEdgeKinds compares each returned path by its ordered relationship kinds.
func assertPathEdgeKinds(expected [][]string) resultAssertion {
	return func(t *testing.T, result queryResult, _ assertionContext) {
		t.Helper()

		got := make([]string, 0, len(result.rows))

		for _, path := range collectPaths(t, result) {
			got = append(got, pathEdgeKindSignature(t, path))
		}

		want := make([]string, len(expected))

		for idx, expectedKinds := range expected {
			want[idx] = strings.Join(expectedKinds, corpusPathSeparator)
		}

		assertStringMultiset(t, got, want, "path edge kind sequences")
	}
}

// assertRelationshipListKinds compares each relationship-list projection by ordered kind names.
func assertRelationshipListKinds(expected [][]string) resultAssertion {
	return func(t *testing.T, result queryResult, _ assertionContext) {
		t.Helper()

		got := make([]string, 0, len(result.rows))

		for _, row := range result.rows {
			for _, rawVal := range row.values {
				var relationshipPointers []*graph.Relationship
				if result.mapper.Map(rawVal, &relationshipPointers) {
					got = append(got, relationshipListKindSignature(t, relationshipPointers))
					continue
				}

				var relationships []graph.Relationship
				if result.mapper.Map(rawVal, &relationships) {
					got = append(got, relationshipValueListKindSignature(t, relationships))
				}
			}
		}

		want := make([]string, len(expected))

		for idx, expectedKinds := range expected {
			want[idx] = strings.Join(expectedKinds, corpusPathSeparator)
		}

		assertStringMultiset(t, got, want, "relationship-list kind sequences")
	}
}

// pathNodeIDSignature renders a path as an ordered fixture-node-ID sequence.
func pathNodeIDSignature(t *testing.T, path graph.Path, ctx assertionContext) string {
	t.Helper()

	nodeIDs := make([]string, len(path.Nodes))

	for idx, node := range path.Nodes {
		if node == nil {
			t.Fatalf("path contains nil node at index %d", idx)
		}

		nodeIDs[idx] = ctx.fixtureID(t, node.ID)
	}

	return strings.Join(nodeIDs, corpusPathSeparator)
}

// pathEdgeKindSignature renders a path as an ordered relationship-kind sequence.
func pathEdgeKindSignature(t *testing.T, path graph.Path) string {
	t.Helper()

	edgeKinds := make([]string, len(path.Edges))

	for idx, edge := range path.Edges {
		if edge == nil {
			t.Fatalf("path contains nil edge at index %d", idx)
		}

		if edge.Kind == nil {
			t.Fatalf("path edge at index %d has nil kind", idx)
		}

		edgeKinds[idx] = edge.Kind.String()
	}

	return strings.Join(edgeKinds, corpusPathSeparator)
}

// relationshipListKindSignature renders a relationship-pointer slice as an ordered kind sequence.
func relationshipListKindSignature(t *testing.T, relationships []*graph.Relationship) string {
	t.Helper()

	edgeKinds := make([]string, len(relationships))

	for idx, relationship := range relationships {
		if relationship == nil {
			t.Fatalf("relationship list contains nil relationship at index %d", idx)
		}

		if relationship.Kind == nil {
			t.Fatalf("relationship list item at index %d has nil kind", idx)
		}

		edgeKinds[idx] = relationship.Kind.String()
	}

	return strings.Join(edgeKinds, corpusPathSeparator)
}

// relationshipValueListKindSignature renders a relationship-value slice as an ordered kind sequence.
func relationshipValueListKindSignature(t *testing.T, relationships []graph.Relationship) string {
	t.Helper()

	edgeKinds := make([]string, len(relationships))

	for idx, relationship := range relationships {
		if relationship.Kind == nil {
			t.Fatalf("relationship list item at index %d has nil kind", idx)
		}

		edgeKinds[idx] = relationship.Kind.String()
	}

	return strings.Join(edgeKinds, corpusPathSeparator)
}

// collectPaths maps every path-valued result cell into a graph path.
func collectPaths(t *testing.T, result queryResult) []graph.Path {
	t.Helper()

	var paths []graph.Path

	for _, row := range result.rows {
		for _, rawVal := range row.values {
			var path graph.Path
			if result.mapper.Map(rawVal, &path) {
				paths = append(paths, path)
			}
		}
	}

	return paths
}

// collectRelationships maps standalone relationships and relationships nested
// in returned paths into one slice.
func collectRelationships(t *testing.T, result queryResult) []graph.Relationship {
	t.Helper()

	var relationships []graph.Relationship

	for _, row := range result.rows {
		for _, rawVal := range row.values {
			var relationship graph.Relationship
			if result.mapper.Map(rawVal, &relationship) {
				relationships = append(relationships, relationship)
			}

			var path graph.Path
			if result.mapper.Map(rawVal, &path) {
				for _, pathRelationship := range path.Edges {
					if pathRelationship != nil {
						relationships = append(relationships, *pathRelationship)
					}
				}
			}
		}
	}

	return relationships
}

// nodeRecordSignature renders a returned node into a stable fixture ID, sorted kinds, and property signature.
func nodeRecordSignature(t *testing.T, node graph.Node, ctx assertionContext) string {
	t.Helper()

	kinds := node.Kinds.Strings()
	sort.Strings(kinds)

	return strings.Join([]string{
		ctx.fixtureID(t, node.ID),
		strings.Join(kinds, corpusListSeparator),
		propertyMapSignature(node.Properties.MapOrEmpty()),
	}, corpusComponentSeparator)
}

// expectedNodeRecordSignature renders a node expectation in the same canonical form as a returned node.
func expectedNodeRecordSignature(node nodeExpectation) string {
	kinds := append([]string(nil), node.Kinds...)
	sort.Strings(kinds)

	return strings.Join([]string{
		node.ID,
		strings.Join(kinds, corpusListSeparator),
		propertyMapSignature(node.Props),
	}, corpusComponentSeparator)
}

// relationshipRecordSignature renders a returned relationship into canonical fixture endpoints, kind, and optional properties.
func relationshipRecordSignature(t *testing.T, relationship graph.Relationship, ctx assertionContext, includeProperties bool) string {
	t.Helper()

	kind := ""
	if relationship.Kind != nil {
		kind = relationship.Kind.String()
	}

	parts := []string{
		ctx.fixtureID(t, relationship.StartID),
		ctx.fixtureID(t, relationship.EndID),
		kind,
	}
	if includeProperties {
		parts = append(parts, propertyMapSignature(relationship.Properties.MapOrEmpty()))
	}

	return strings.Join(parts, corpusComponentSeparator)
}

// pathRelationshipRecordSignature renders a path's ordered relationships into one canonical comparison value.
func pathRelationshipRecordSignature(t *testing.T, path graph.Path, ctx assertionContext) string {
	t.Helper()

	parts := make([]string, 0, len(path.Edges))

	for _, relationship := range path.Edges {
		if relationship == nil {
			t.Fatal("path contains a nil relationship")
		}
		parts = append(parts, relationshipRecordSignature(t, *relationship, ctx, true))
	}

	return strings.Join(parts, corpusRelationshipSeparator)
}

// expectedRelationshipRecordSignature renders a relationship expectation in the same canonical form as a returned relationship.
func expectedRelationshipRecordSignature(relationship edgeExpectation, includeProperties bool) string {
	parts := []string{relationship.Start, relationship.End, relationship.Kind}
	if includeProperties {
		parts = append(parts, propertyMapSignature(relationship.Props))
	}

	return strings.Join(parts, corpusComponentSeparator)
}

// propertyMapSignature renders properties in key order using canonical scalar
// signatures.
func propertyMapSignature(properties map[string]any) string {
	keys := make([]string, 0, len(properties))

	for key := range properties {
		keys = append(keys, key)
	}

	sort.Strings(keys)

	parts := make([]string, len(keys))

	for idx, key := range keys {
		parts[idx] = key + corpusPropertyAssignment + scalarSignature(properties[key])
	}

	return strings.Join(parts, corpusPropertySeparator)
}

// relationshipMatches reports whether a relationship satisfies the expected
// fixture endpoints, kind, and property subset.
func relationshipMatches(t *testing.T, relationship graph.Relationship, expected edgeExpectation, ctx assertionContext) bool {
	t.Helper()

	if expected.Start != "" && ctx.fixtureID(t, relationship.StartID) != expected.Start {
		return false
	}

	if expected.End != "" && ctx.fixtureID(t, relationship.EndID) != expected.End {
		return false
	}

	if expected.Kind != "" {
		if relationship.Kind == nil || relationship.Kind.String() != expected.Kind {
			return false
		}
	}

	return propertiesMatch(relationship.Properties, expected.Props)
}

// propertiesMatch reports whether properties contains every expected key with an equivalent value.
func propertiesMatch(properties *graph.Properties, expected map[string]any) bool {
	if len(expected) == 0 {
		return true
	}

	if properties == nil {
		return false
	}

	for key, expectedValue := range expected {
		actualValue := properties.Get(key).Any()
		if scalarSignature(actualValue) != scalarSignature(expectedValue) {
			return false
		}
	}

	return true
}

// assertStringMultiset compares string collections after sorting copies and reports label on mismatch.
func assertStringMultiset(t *testing.T, got, expected []string, label string) {
	t.Helper()

	var (
		sortedActual   = append([]string(nil), got...)
		sortedExpected = append([]string(nil), expected...)
	)

	sort.Strings(sortedActual)
	sort.Strings(sortedExpected)

	if len(sortedActual) != len(sortedExpected) {
		t.Fatalf("%s count: got %d, want %d\n  got:  %v\n  want: %v", label, len(sortedActual), len(sortedExpected), sortedActual, sortedExpected)
	}

	for idx := range sortedActual {
		if sortedActual[idx] != sortedExpected[idx] {
			t.Fatalf("%s mismatch at index %d:\n  got:  %v\n  want: %v", label, idx, sortedActual, sortedExpected)
		}
	}
}
