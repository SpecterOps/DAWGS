package pg

import (
	"bytes"
	"context"
	"fmt"
	"strconv"

	"github.com/jackc/pgtype"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/specterops/dawgs/cypher/models/cypher"
	"github.com/specterops/dawgs/cypher/models/pgsql"
	"github.com/specterops/dawgs/drivers/pg/model"
	sql "github.com/specterops/dawgs/drivers/pg/query"
	"github.com/specterops/dawgs/graph"
)

const (
	// LargeNodeUpdateThreshold is the node count above which batch updates use
	// the large-update execution path.
	LargeNodeUpdateThreshold = 1_000_000

	// kindArrayOpenDelimiter starts a PostgreSQL array of kind identifiers.
	kindArrayOpenDelimiter = '{'

	// kindArrayCloseDelimiter ends a PostgreSQL array of kind identifiers.
	kindArrayCloseDelimiter = '}'

	// kindArrayElementDelimiter separates PostgreSQL kind-array elements.
	kindArrayElementDelimiter = ','

	// bulkNodeFirstOrdinal is PostgreSQL WITH ORDINALITY's first input position.
	bulkNodeFirstOrdinal = 1
)

// Int2ArrayEncoder reuses scratch memory when binding PostgreSQL kind arrays.
type Int2ArrayEncoder struct {
	// buffer holds reusable textual array scratch space.
	buffer *bytes.Buffer
}

// Encode serializes kind IDs as a PostgreSQL int2 array using reusable scratch space.
func (s *Int2ArrayEncoder) Encode(values []int16) string {
	s.buffer.Reset()
	s.buffer.WriteRune(kindArrayOpenDelimiter)

	for idx, value := range values {
		if idx > 0 {
			s.buffer.WriteRune(kindArrayElementDelimiter)
		}

		s.buffer.WriteString(strconv.Itoa(int(value)))
	}

	s.buffer.WriteRune(kindArrayCloseDelimiter)
	return s.buffer.String()
}

// BatchExecution supplies only the dependencies used by shared buffer SQL and typed builders.
// Every callback and row stream is borrowed for the runner's delegate lifetime.
// The caller establishes SQL before invoking work and owns its single completion.
type BatchExecution struct {
	// Context carries this SQL unit's admission, cancellation and deadline.
	Context context.Context

	// Kinds resolves and registers kinds inside this unit's metadata boundary.
	Kinds KindMapper

	// ResolveGraph services metadata and resolves the current lazy graph target.
	ResolveGraph func() (model.Graph, error)

	// ExecSQL executes a statement inside this same SQL unit.
	ExecSQL func(context.Context, string, ...any) (pgconn.CommandTag, error)

	// QuerySQL retains row execution and cleanup on this same SQL unit.
	QuerySQL func(context.Context, string, ...any) (pgx.Rows, error)

	// CopyFrom streams staging rows inside this same SQL unit.
	CopyFrom func(context.Context, pgx.Identifier, []string, pgx.CopyFromSource) (int64, error)

	// QueryAST preserves typed dispatch and result ownership for immediate operations.
	QueryAST func(*cypher.RegularQuery) graph.Result

	// atomic retains native private-transaction behavior; external runners already own SQL.
	atomic func(func(BatchExecution) error) error
}

// BatchRunner executes work once in a caller-owned mutation unit, including result consumption.
// A nil target selects the configured default; non-nil targets retain explicit empty names.
// Returning an error prevents further buffer execution. Runners must not replay work.
// The runner itself owns SQL commit after work returns and reports publication failures too.
type BatchRunner func(context.Context, *graph.Graph, func(BatchExecution) error) error

// MutationBatch buffers PostgreSQL mutations without owning admission, SQL begin or commit.
// Each actual flush calls the injected runner once. Close discards pending work.
// Use from the batch delegate goroutine; retained builders expire with Close.
type MutationBatch struct {
	// pendingError retains the first operation failure and prevents subsequent SQL dispatch.
	pendingError error

	// ctx scopes database operations performed while flushing buffered mutations.
	ctx context.Context

	// run supplies a caller-owned SQL unit for each actual flush or immediate query.
	run BatchRunner

	// target retains a lazy explicit graph selection, including an empty graph name.
	target *graph.Graph

	// flushOnSwitch preserves the native legacy selection policy while external units flush first.
	flushOnSwitch bool

	// durableEndpoints flushes pending node creates before independently committed edges.
	durableEndpoints bool

	// closed prevents buffered work and lazy builders from escaping the batch delegate.
	closed bool

	// nodeDeletionBuffer retains node identifiers awaiting a bulk delete.
	nodeDeletionBuffer []graph.ID

	// relationshipDeletionBuffer retains relationship identifiers awaiting a bulk delete.
	relationshipDeletionBuffer []graph.ID

	// nodeCreateBuffer retains nodes awaiting a bulk insert.
	nodeCreateBuffer []*graph.Node

	// nodeUpdateBuffer retains complete node replacements awaiting a bulk update.
	nodeUpdateBuffer []*graph.Node

	// nodeUpdateByBuffer retains identity-property node upserts awaiting validation and execution.
	nodeUpdateByBuffer []graph.NodeUpdate

	// relationshipCreateBuffer retains relationships awaiting conflict coalescing and insertion.
	relationshipCreateBuffer []*graph.Relationship

	// relationshipUpdateByBuffer retains identity-based relationship upserts awaiting validation and execution.
	relationshipUpdateByBuffer []graph.RelationshipUpdate

	// batchWriteSize is the buffer length above which an automatic flush runs.
	batchWriteSize int

	// kindIDEncoder reuses one buffer when serializing PostgreSQL int2 arrays for node writes.
	kindIDEncoder Int2ArrayEncoder
}

// NewMutationBatch constructs reusable buffers without acquiring SQL or metadata resources.
// Each flush, bulk create and immediate typed operation uses run; buffers never commit SQL.
func NewMutationBatch(ctx context.Context, config graph.BatchConfig, run BatchRunner) *MutationBatch {
	return &MutationBatch{
		ctx:              ctx,
		run:              run,
		batchWriteSize:   config.BatchSize,
		flushOnSwitch:    true,
		durableEndpoints: true,
		kindIDEncoder: Int2ArrayEncoder{
			buffer: &bytes.Buffer{},
		},
	}
}

// batchSQL is the SQL surface used by shared bulk algorithms, without lifecycle methods.
type batchSQL interface {
	// Exec executes one statement using the bound execution.
	Exec(context.Context, string, ...any) (pgconn.CommandTag, error)

	// Query executes a streaming statement using the bound execution.
	Query(context.Context, string, ...any) (pgx.Rows, error)
}

// batchWriter borrows buffer state and explicit SQL dependencies during a single mutation unit.
type batchWriter struct {
	// MutationBatch retains the buffers modified by this SQL unit.
	*MutationBatch

	// execution belongs to the caller's already established SQL transaction.
	execution BatchExecution
}

// batchSQLCallbacks adapts explicit SQL functions to the private bulk helper dependency.
type batchSQLCallbacks struct {
	// execution retains only the current caller's SQL callbacks.
	execution BatchExecution
}

// CreateNode buffers a node and flushes after the configured threshold is exceeded.
func (s *MutationBatch) CreateNode(node *graph.Node) error {
	if err := s.usable(); err != nil {
		return err
	}

	s.nodeCreateBuffer = append(s.nodeCreateBuffer, node)
	return s.tryFlush(s.batchWriteSize)
}

// createNodes executes node creation inside the caller's established commit boundary.
func (s *batchWriter) createNodes(nodes []*graph.Node) ([]graph.ID, error) {
	if len(nodes) == 0 {
		return nil, nil
	}
	if err := s.prepareMutation(); err != nil {
		return nil, err
	}

	var (
		kindIDSlices  = make([]string, len(nodes))
		properties    = make([]pgtype.JSONB, len(nodes))
		kindIDEncoder = Int2ArrayEncoder{
			buffer: &bytes.Buffer{},
		}
	)

	for index, node := range nodes {
		if node == nil {
			return nil, fmt.Errorf("bulk create node %d is nil", index)
		}

		if mappedKindIDs, err := s.execution.Kinds.AssertKinds(s.execution.Context, node.Kinds); err != nil {
			return nil, fmt.Errorf("unable to map kinds: %w", err)
		} else {
			kindIDSlices[index] = kindIDEncoder.Encode(mappedKindIDs)
		}

		if propertiesJSONB, err := pgsql.PropertiesToJSONB(node.Properties); err != nil {
			return nil, err
		} else {
			properties[index] = propertiesJSONB
		}
	}

	graphTarget, err := s.execution.ResolveGraph()
	if err != nil {
		return nil, err
	}

	createdIDs := make([]graph.ID, len(nodes))
	if err := s.atomically(func(writer *batchWriter) error {
		rows, err := writer.sql().Query(writer.execution.Context, createNodesReturningIDsStatement, graphTarget.ID, kindIDSlices, properties)
		if err != nil {
			return err
		}
		defer rows.Close()

		seen := make([]bool, len(nodes))

		for rows.Next() {
			var (
				ordinal int64
				id      int64
			)
			if err := rows.Scan(&ordinal, &id); err != nil {
				return err
			}
			if id < 0 || ordinal < bulkNodeFirstOrdinal || ordinal > int64(len(nodes)) || seen[ordinal-bulkNodeFirstOrdinal] {
				return fmt.Errorf("bulk create returned invalid node ordinal %d", ordinal)
			}
			createdIDs[ordinal-bulkNodeFirstOrdinal] = graph.ID(id)
			seen[ordinal-bulkNodeFirstOrdinal] = true
		}

		if err := rows.Err(); err != nil {
			return err
		}
		rows.Close()

		for index, found := range seen {
			if !found {
				return fmt.Errorf("bulk create did not return node ordinal %d", index+bulkNodeFirstOrdinal)
			}
		}

		return nil
	}); err != nil {
		return nil, err
	}

	return createdIDs, nil
}

// UpdateNodeBy buffers an identity-based upsert for the next admitted flush.
func (s *MutationBatch) UpdateNodeBy(update graph.NodeUpdate) error {
	if err := s.usable(); err != nil {
		return err
	}

	s.nodeUpdateByBuffer = append(s.nodeUpdateByBuffer, update)
	return s.tryFlush(s.batchWriteSize)
}

// largeUpdate performs a bulk node update using PostgreSQL's COPY FROM to stream
// nodes into a temporary staging table and then MERGE INTO the live node partition.
// This path is more efficient than a parameterised UPDATE for very large batches
// (see LargeNodeUpdateThreshold).
func (s *batchWriter) largeUpdate(nodes []*graph.Node) error {
	if err := s.prepareMutation(); err != nil {
		return err
	}

	nodeRows := NewLargeNodeUpdateRows(len(nodes))
	if err := nodeRows.appendAllWithMapper(s.execution.Context, nodes, s.execution.Kinds, s.kindIDEncoder); err != nil {
		return err
	}

	graphTarget, err := s.execution.ResolveGraph()
	if err != nil {
		return err
	}

	return s.atomically(func(writer *batchWriter) error {
		if _, err := writer.sql().Exec(writer.execution.Context, sql.FormatCreateNodeUpdateStagingTable(sql.NodeUpdateStagingTable)); err != nil {
			return fmt.Errorf("creating node update staging table: %w", err)
		}

		// Stream the rows into the staging table via COPY FROM.
		if _, err := writer.execution.CopyFrom(
			writer.execution.Context,
			pgx.Identifier{sql.NodeUpdateStagingTable},
			sql.NodeUpdateStagingColumns,
			pgx.CopyFromRows(nodeRows.Rows()),
		); err != nil {
			return fmt.Errorf("copying nodes into staging table: %w", err)
		}

		if _, err := writer.sql().Exec(writer.execution.Context, sql.FormatMergeNodeLargeUpdate(graphTarget, sql.NodeUpdateStagingTable)); err != nil {
			return fmt.Errorf("merging node updates from staging table: %w", err)
		}

		return nil
	})
}

// LargeNodeUpdateRows accumulates encoded node rows for bulk loading via COPY FROM.
// The column order matches sql.NodeUpdateStagingColumns.
type LargeNodeUpdateRows struct {
	// rows contains COPY values in staging-column order.
	rows [][]any
}

// NewLargeNodeUpdateRows allocates column-ordered COPY staging rows.
func NewLargeNodeUpdateRows(size int) *LargeNodeUpdateRows {
	return &LargeNodeUpdateRows{
		rows: make([][]any, 0, size),
	}
}

// Rows borrows the encoded staging rows in PostgreSQL column order.
func (s *LargeNodeUpdateRows) Rows() [][]any {
	return s.rows
}

// appendWithMapper encodes mutation values using the current SQL unit's kind mapping.
func (s *LargeNodeUpdateRows) appendWithMapper(ctx context.Context, node *graph.Node, kindMapper KindMapper, kindIDEncoder Int2ArrayEncoder) error {
	if addedKindIDs, err := kindMapper.AssertKinds(ctx, node.Kinds); err != nil {
		return fmt.Errorf("mapping added kinds for node %d: %w", node.ID, err)
	} else if deletedKindIDs, err := kindMapper.AssertKinds(ctx, node.DeletedKinds); err != nil {
		return fmt.Errorf("mapping deleted kinds for node %d: %w", node.ID, err)
	} else if propertiesJSONB, err := pgsql.PropertiesToJSONB(node.Properties); err != nil {
		return fmt.Errorf("encoding properties for node %d: %w", node.ID, err)
	} else {
		s.rows = append(s.rows, []any{
			node.ID.Int64(),
			kindIDEncoder.Encode(addedKindIDs),
			kindIDEncoder.Encode(deletedKindIDs),
			string(propertiesJSONB.Bytes),
			pgsql.DeletedPropertiesToString(node.Properties),
		})

		return nil
	}
}

// appendAllWithMapper encodes every node and appends its row to the accumulator.
func (s *LargeNodeUpdateRows) appendAllWithMapper(ctx context.Context, nodes []*graph.Node, kindMapper KindMapper, kindIDEncoder Int2ArrayEncoder) error {
	for _, node := range nodes {
		if err := s.appendWithMapper(ctx, node, kindMapper, kindIDEncoder); err != nil {
			return err
		}
	}

	return nil
}

// UpdateNodes buffers node changes or sends very large inputs through COPY staging.
func (s *MutationBatch) UpdateNodes(nodes []*graph.Node) error {
	if err := s.usable(); err != nil {
		return err
	}

	if len(nodes) > LargeNodeUpdateThreshold {
		return s.largeUpdate(nodes)
	}

	for _, node := range nodes {
		s.nodeUpdateBuffer = append(s.nodeUpdateBuffer, node)
		if err := s.tryFlush(s.batchWriteSize); err != nil {
			return err
		}
	}

	return nil
}

// flushNodeDeleteBuffer deletes the buffered node IDs and clears the buffer after a successful execution.
func (s *batchWriter) flushNodeDeleteBuffer() error {
	if _, err := s.sql().Exec(s.execution.Context, deleteNodeWithIDStatement, s.nodeDeletionBuffer); err != nil {
		return err
	}

	s.nodeDeletionBuffer = s.nodeDeletionBuffer[:0]
	return nil
}

// flushRelationshipDeleteBuffer deletes the buffered relationship IDs and clears the buffer after a successful execution.
func (s *batchWriter) flushRelationshipDeleteBuffer() error {
	if _, err := s.sql().Exec(s.execution.Context, deleteEdgeWithIDStatement, s.relationshipDeletionBuffer); err != nil {
		return err
	}

	s.relationshipDeletionBuffer = s.relationshipDeletionBuffer[:0]
	return nil
}

// flushNodeCreateBuffer rejects mixed ID allocation modes and dispatches the buffered nodes to the matching insert path.
func (s *batchWriter) flushNodeCreateBuffer() error {
	if err := s.prepareMutation(); err != nil {
		return err
	}

	var (
		withoutIDs = false
		withIDs    = false
	)

	for _, node := range s.nodeCreateBuffer {
		if node.ID == 0 || node.ID == graph.UnregisteredNodeID {
			withoutIDs = true
		} else {
			withIDs = true
		}

		if withIDs && withoutIDs {
			return fmt.Errorf("batch may not mix preset node IDs with entries that require an auto-generated ID")
		}
	}

	if withoutIDs {
		return s.flushNodeCreateBufferWithoutIDs()
	}

	return s.flushNodeCreateBufferWithIDs()
}

// flushNodeCreateBufferWithIDs inserts buffered nodes whose IDs were assigned by the caller.
func (s *batchWriter) flushNodeCreateBufferWithIDs() error {
	var (
		numCreates    = len(s.nodeCreateBuffer)
		nodeIDs       = make([]uint64, numCreates)
		kindIDSlices  = make([]string, numCreates)
		kindIDEncoder = Int2ArrayEncoder{
			buffer: &bytes.Buffer{},
		}
		properties = make([]pgtype.JSONB, numCreates)
	)

	for idx, nextNode := range s.nodeCreateBuffer {
		nodeIDs[idx] = nextNode.ID.Uint64()

		if mappedKindIDs, err := s.execution.Kinds.AssertKinds(s.execution.Context, nextNode.Kinds); err != nil {
			return fmt.Errorf("unable to map kinds %w", err)
		} else {
			kindIDSlices[idx] = kindIDEncoder.Encode(mappedKindIDs)
		}

		if propertiesJSONB, err := pgsql.PropertiesToJSONB(nextNode.Properties); err != nil {
			return err
		} else {
			properties[idx] = propertiesJSONB
		}
	}

	if graphTarget, err := s.execution.ResolveGraph(); err != nil {
		return err
	} else if _, err := s.sql().Exec(s.execution.Context, createNodeWithIDBatchStatement, graphTarget.ID, nodeIDs, kindIDSlices, properties); err != nil {
		return err
	}

	s.nodeCreateBuffer = s.nodeCreateBuffer[:0]
	return nil
}

// flushNodeCreateBufferWithoutIDs inserts buffered nodes using database-generated IDs.
func (s *batchWriter) flushNodeCreateBufferWithoutIDs() error {
	var (
		numCreates    = len(s.nodeCreateBuffer)
		kindIDSlices  = make([]string, numCreates)
		kindIDEncoder = Int2ArrayEncoder{
			buffer: &bytes.Buffer{},
		}
		properties = make([]pgtype.JSONB, numCreates)
	)

	for idx, nextNode := range s.nodeCreateBuffer {
		if mappedKindIDs, err := s.execution.Kinds.AssertKinds(s.execution.Context, nextNode.Kinds); err != nil {
			return fmt.Errorf("unable to map kinds %w", err)
		} else {
			kindIDSlices[idx] = kindIDEncoder.Encode(mappedKindIDs)
		}

		if propertiesJSONB, err := pgsql.PropertiesToJSONB(nextNode.Properties); err != nil {
			return err
		} else {
			properties[idx] = propertiesJSONB
		}
	}

	if graphTarget, err := s.execution.ResolveGraph(); err != nil {
		return err
	} else if _, err := s.sql().Exec(s.execution.Context, createNodeWithoutIDBatchStatement, graphTarget.ID, kindIDSlices, properties); err != nil {
		return err
	}

	s.nodeCreateBuffer = s.nodeCreateBuffer[:0]
	return nil
}

// flushNodeUpsertBatch validates and executes one identity-based node upsert batch for the target graph.
func (s *batchWriter) flushNodeUpsertBatch(updates *sql.NodeUpdateBatch) error {
	if err := s.prepareMutation(); err != nil {
		return err
	}

	parameters := NewNodeUpsertParameters(len(updates.Updates))

	if err := parameters.appendAllWithMapper(s.execution.Context, updates, s.execution.Kinds, s.kindIDEncoder); err != nil {
		return err
	}

	for _, update := range updates.Updates {
		if len(update.Node.DeletedKinds) > 0 {
			return s.atomically(func(writer *batchWriter) error {
				return writer.flushNodeUpsertBatchWithDriver(updates, parameters, writer.sql())
			})
		}
	}

	return s.flushNodeUpsertBatchWithDriver(updates, parameters, s.sql())
}

// flushNodeUpsertBatchWithDriver resolves node IDs and applies kind removals on the same SQL executor.
func (s *batchWriter) flushNodeUpsertBatchWithDriver(updates *sql.NodeUpdateBatch, parameters *NodeUpsertParameters, executor batchSQL) error {
	if graphTarget, err := s.execution.ResolveGraph(); err != nil {
		return err
	} else {
		statement := sql.FormatNodeUpsert(graphTarget, updates.IdentityProperties)

		if rows, err := executor.Query(s.execution.Context, statement, parameters.Format(graphTarget)...); err != nil {
			return err
		} else {
			defer rows.Close()

			idFutureIndex := 0

			for rows.Next() {
				if err := rows.Scan(&parameters.IDFutures[idFutureIndex].Value); err != nil {
					return err
				}

				idFutureIndex++
			}

			if err := rows.Err(); err != nil {
				return err
			}
			rows.Close()
		}
	}

	if removals := nodeUpsertKindRemovals(updates); len(removals) > 0 {
		return s.flushNodeUpdateBatchWithDriver(removals, executor)
	}

	return nil
}

// nodeUpsertKindRemovals binds kind-removal intent to the IDs resolved by the
// upsert. Apply these through the existing update-by-ID path in the same
// transaction; an upsert's conflict clause only merges properties and kinds.
func nodeUpsertKindRemovals(updates *sql.NodeUpdateBatch) []*graph.Node {
	var removals []*graph.Node

	for _, update := range updates.Updates {
		if len(update.Node.DeletedKinds) > 0 {
			node := graph.NewNode(update.IDFuture.Value, graph.NewProperties())
			node.DeletedKinds = update.Node.DeletedKinds.Copy()
			removals = append(removals, node)
		}
	}

	return removals
}

// tryFlushNodeUpdateByBuffer validates, writes, and clears the buffered identity-based node updates.
func (s *MutationBatch) tryFlushNodeUpdateByBuffer() error {
	if updates, err := sql.ValidateNodeUpdateByBatch(s.nodeUpdateByBuffer); err != nil {
		return err
	} else if err := s.flushNodeUpsertBatch(updates); err != nil {
		return err
	}

	s.nodeUpdateByBuffer = s.nodeUpdateByBuffer[:0]
	return nil
}

// flushNodeUpdateBatch writes complete node replacements for the supplied nodes.
func (s *batchWriter) flushNodeUpdateBatch(nodes []*graph.Node) error {
	if err := s.prepareMutation(); err != nil {
		return err
	}

	return s.flushNodeUpdateBatchWithDriver(nodes, s.sql())
}

// flushNodeUpdateBatchWithDriver applies ID-addressed kind and property deltas through the supplied SQL owner.
func (s *batchWriter) flushNodeUpdateBatchWithDriver(nodes []*graph.Node, executor batchSQL) error {
	parameters := NewNodeUpdateParameters(len(nodes))

	if err := parameters.appendAllWithMapper(s.execution.Context, nodes, s.execution.Kinds, s.kindIDEncoder); err != nil {
		return err
	}

	if graphTarget, err := s.execution.ResolveGraph(); err != nil {
		return err
	} else {
		statement := sql.FormatNodesUpdate(graphTarget)

		if rows, err := executor.Query(s.execution.Context, statement, parameters.Format()...); err != nil {
			return err
		} else {
			rows.Close()

			return rows.Err()
		}
	}
}

// tryFlushNodeUpdateBuffer writes and clears the buffered complete node updates.
func (s *MutationBatch) tryFlushNodeUpdateBuffer() error {
	if err := s.flushNodeUpdateBatch(s.nodeUpdateBuffer); err != nil {
		return err
	}

	s.nodeUpdateBuffer = s.nodeUpdateBuffer[:0]
	return nil
}

// NodeUpdateParameters retains parallel bindings for node kind and property deltas.
type NodeUpdateParameters struct {
	// NodeIDs identifies existing nodes in update-row order.
	NodeIDs []graph.ID

	// KindSlices contains kind IDs to add for each node.
	KindSlices []string

	// DeletedKindSlices contains kind IDs to remove for each node.
	DeletedKindSlices []string

	// Properties contains property additions or replacements for each node.
	Properties []pgtype.JSONB

	// DeletedProperties contains property names to remove for each node.
	DeletedProperties []string
}

// NewNodeUpdateParameters allocates parallel bindings for ID-addressed node updates.
func NewNodeUpdateParameters(size int) *NodeUpdateParameters {
	return &NodeUpdateParameters{
		NodeIDs:           make([]graph.ID, 0, size),
		KindSlices:        make([]string, 0, size),
		DeletedKindSlices: make([]string, 0, size),
		Properties:        make([]pgtype.JSONB, 0, size),
		DeletedProperties: make([]string, 0, size),
	}
}

// Format returns positional bindings in the SQL statement's column order.
func (s *NodeUpdateParameters) Format() []any {
	return []any{
		s.NodeIDs,
		s.KindSlices,
		s.DeletedKindSlices,
		s.Properties,
		s.DeletedProperties,
	}
}

// appendWithMapper encodes mutation values using the current SQL unit's kind mapping.
func (s *NodeUpdateParameters) appendWithMapper(ctx context.Context, node *graph.Node, kindMapper KindMapper, kindIDEncoder Int2ArrayEncoder) error {
	s.NodeIDs = append(s.NodeIDs, node.ID)

	if mappedKindIDs, err := kindMapper.AssertKinds(ctx, node.Kinds); err != nil {
		return fmt.Errorf("unable to map kinds %w", err)
	} else {
		s.KindSlices = append(s.KindSlices, kindIDEncoder.Encode(mappedKindIDs))
	}

	if mappedKindIDs, err := kindMapper.AssertKinds(ctx, node.DeletedKinds); err != nil {
		return fmt.Errorf("unable to map kinds %w", err)
	} else {
		s.DeletedKindSlices = append(s.DeletedKindSlices, kindIDEncoder.Encode(mappedKindIDs))
	}

	if propertiesJSONB, err := pgsql.PropertiesToJSONB(node.Properties); err != nil {
		return err
	} else {
		s.Properties = append(s.Properties, propertiesJSONB)
	}

	s.DeletedProperties = append(s.DeletedProperties, pgsql.DeletedPropertiesToString(node.Properties))

	return nil
}

// appendAllWithMapper encodes every mutation using the current SQL unit's kind mapping.
func (s *NodeUpdateParameters) appendAllWithMapper(ctx context.Context, nodes []*graph.Node, kindMapper KindMapper, kindIDEncoder Int2ArrayEncoder) error {
	for _, node := range nodes {
		if err := s.appendWithMapper(ctx, node, kindMapper, kindIDEncoder); err != nil {
			return err
		}
	}

	return nil
}

// NodeUpsertParameters retains insert bindings and resolved IDs for node identity upserts.
type NodeUpsertParameters struct {
	// IDFutures receives input-correlated IDs for prerequisite relationships and kind removals.
	IDFutures []*sql.Future[graph.ID]

	// KindIDSlices contains asserted kind IDs in insert-row order.
	KindIDSlices []string

	// Properties contains identity and update properties in insert-row order.
	Properties []pgtype.JSONB
}

// NewNodeUpsertParameters allocates node-upsert bindings and resolved-ID destinations.
func NewNodeUpsertParameters(size int) *NodeUpsertParameters {
	return &NodeUpsertParameters{
		IDFutures:    make([]*sql.Future[graph.ID], 0, size),
		KindIDSlices: make([]string, 0, size),
		Properties:   make([]pgtype.JSONB, 0, size),
	}
}

// Format returns positional bindings in the SQL statement's column order.
func (s *NodeUpsertParameters) Format(graphTarget model.Graph) []any {
	return []any{
		graphTarget.ID,
		s.KindIDSlices,
		s.Properties,
	}
}

// appendWithMapper encodes mutation values using the current SQL unit's kind mapping.
func (s *NodeUpsertParameters) appendWithMapper(ctx context.Context, update *sql.NodeUpdate, kindMapper KindMapper, kindIDEncoder Int2ArrayEncoder) error {
	s.IDFutures = append(s.IDFutures, update.IDFuture)

	if mappedKindIDs, err := kindMapper.AssertKinds(ctx, update.Node.Kinds); err != nil {
		return fmt.Errorf("unable to map kinds %w", err)
	} else {
		s.KindIDSlices = append(s.KindIDSlices, kindIDEncoder.Encode(mappedKindIDs))
	}

	if propertiesJSONB, err := pgsql.PropertiesToJSONB(update.Node.Properties); err != nil {
		return err
	} else {
		s.Properties = append(s.Properties, propertiesJSONB)
	}

	return nil
}

// appendAllWithMapper encodes every mutation using the current SQL unit's kind mapping.
func (s *NodeUpsertParameters) appendAllWithMapper(ctx context.Context, updates *sql.NodeUpdateBatch, kindMapper KindMapper, kindIDEncoder Int2ArrayEncoder) error {
	for _, nextUpdate := range updates.Updates {
		if err := s.appendWithMapper(ctx, nextUpdate, kindMapper, kindIDEncoder); err != nil {
			return err
		}
	}

	return nil
}

// RelationshipUpdateByParameters retains relationship bindings after prerequisite node IDs resolve.
type RelationshipUpdateByParameters struct {
	// StartIDs contains resolved starting-node IDs in upsert-row order.
	StartIDs []graph.ID

	// EndIDs contains resolved ending-node IDs in upsert-row order.
	EndIDs []graph.ID

	// KindIDs contains asserted relationship kind IDs in upsert-row order.
	KindIDs []int16

	// Properties contains merged relationship properties in upsert-row order.
	Properties []pgtype.JSONB
}

// NewRelationshipUpdateByParameters allocates endpoint, kind and property upsert bindings.
func NewRelationshipUpdateByParameters(size int) *RelationshipUpdateByParameters {
	return &RelationshipUpdateByParameters{
		StartIDs:   make([]graph.ID, 0, size),
		EndIDs:     make([]graph.ID, 0, size),
		KindIDs:    make([]int16, 0, size),
		Properties: make([]pgtype.JSONB, 0, size),
	}
}

// Format returns positional bindings in the SQL statement's column order.
func (s *RelationshipUpdateByParameters) Format(graphTarget model.Graph) []any {
	return []any{
		graphTarget.ID,
		s.StartIDs,
		s.EndIDs,
		s.KindIDs,
		s.Properties,
	}
}

// appendWithMapper encodes mutation values using the current SQL unit's kind mapping.
func (s *RelationshipUpdateByParameters) appendWithMapper(ctx context.Context, update *sql.RelationshipUpdate, kindMapper KindMapper) error {
	s.StartIDs = append(s.StartIDs, update.StartID.Value)
	s.EndIDs = append(s.EndIDs, update.EndID.Value)

	if mappedKindIDs, err := kindMapper.AssertKinds(ctx, []graph.Kind{update.Relationship.Kind}); err != nil {
		return err
	} else {
		s.KindIDs = append(s.KindIDs, mappedKindIDs...)
	}

	if propertiesJSONB, err := pgsql.PropertiesToJSONB(update.Relationship.Properties); err != nil {
		return err
	} else {
		s.Properties = append(s.Properties, propertiesJSONB)
	}

	return nil
}

// appendAllWithMapper encodes every mutation using the current SQL unit's kind mapping.
func (s *RelationshipUpdateByParameters) appendAllWithMapper(ctx context.Context, updates *sql.RelationshipUpdateBatch, kindMapper KindMapper) error {
	for _, nextUpdate := range updates.Updates {
		if err := s.appendWithMapper(ctx, nextUpdate, kindMapper); err != nil {
			return err
		}
	}

	return nil
}

// flushRelationshipUpdateByBuffer upserts prerequisite nodes and then applies identity-based relationship updates.
func (s *batchWriter) flushRelationshipUpdateByBuffer(updates *sql.RelationshipUpdateBatch) error {
	if err := s.flushNodeUpsertBatch(updates.NodeUpdates); err != nil {
		return err
	}
	if err := s.prepareMutation(); err != nil {
		return err
	}

	parameters := NewRelationshipUpdateByParameters(len(updates.Updates))

	if err := parameters.appendAllWithMapper(s.execution.Context, updates, s.execution.Kinds); err != nil {
		return err
	}

	if graphTarget, err := s.execution.ResolveGraph(); err != nil {
		return err
	} else {
		statement := sql.FormatRelationshipPartitionUpsert(graphTarget, updates.IdentityProperties)

		if _, err := s.sql().Exec(s.execution.Context, statement, parameters.Format(graphTarget)...); err != nil {
			return err
		}
	}

	return nil
}

// tryFlushRelationshipUpdateByBuffer validates, writes, and clears the buffered identity-based relationship updates.
func (s *MutationBatch) tryFlushRelationshipUpdateByBuffer() error {
	if updateBatch, err := sql.ValidateRelationshipUpdateByBatch(s.relationshipUpdateByBuffer); err != nil {
		return err
	} else if err := s.flushRelationshipUpdateByBuffer(updateBatch); err != nil {
		return err
	}

	s.relationshipUpdateByBuffer = s.relationshipUpdateByBuffer[:0]
	return nil
}

// relationshipCreateBatch stores column-oriented values for one relationship insert statement.
type relationshipCreateBatch struct {
	// startIDs contains each relationship's start-node identifier in insert-row order.
	startIDs []uint64

	// endIDs contains each relationship's end-node identifier in insert-row order.
	endIDs []uint64

	// edgeKindIDs contains each relationship's database kind identifier in insert-row order.
	edgeKindIDs []int16

	// edgePropertyBags contains each relationship's JSONB properties in insert-row order.
	edgePropertyBags []pgtype.JSONB
}

// newRelationshipCreateBatch allocates relationship insert columns with capacity for size rows.
func newRelationshipCreateBatch(size int) *relationshipCreateBatch {
	return &relationshipCreateBatch{
		startIDs:         make([]uint64, 0, size),
		endIDs:           make([]uint64, 0, size),
		edgeKindIDs:      make([]int16, 0, size),
		edgePropertyBags: make([]pgtype.JSONB, 0, size),
	}
}

// Add appends one relationship identity to the parallel insert columns.
func (s *relationshipCreateBatch) Add(startID, endID uint64, edgeKindID int16) {
	s.startIDs = append(s.startIDs, startID)
	s.edgeKindIDs = append(s.edgeKindIDs, edgeKindID)
	s.endIDs = append(s.endIDs, endID)
}

// EncodeProperties encodes relationship property bags in insert-row order.
func (s *relationshipCreateBatch) EncodeProperties(edgePropertiesBatch []*graph.Properties) error {
	for _, edgeProperties := range edgePropertiesBatch {
		if propertiesJSONB, err := pgsql.PropertiesToJSONB(edgeProperties); err != nil {
			return err
		} else {
			s.edgePropertyBags = append(s.edgePropertyBags, propertiesJSONB)
		}
	}

	return nil
}

// relationshipCreateBatchBuilder coalesces duplicate relationship keys while retaining their merged properties.
type relationshipCreateBatchBuilder struct {
	// keyToPropertiesIndex locates the property bag associated with each unique relationship key.
	keyToPropertiesIndex map[relationshipCreateKey]int

	// relationshipUpdateBatch accumulates the column values emitted for unique relationship keys.
	relationshipUpdateBatch *relationshipCreateBatch

	// edgePropertiesBatch retains mergeable properties parallel to relationshipUpdateBatch rows.
	edgePropertiesBatch []*graph.Properties
}

// relationshipCreateKey identifies a relationship by endpoints and kind for conflict coalescing.
type relationshipCreateKey struct {
	// startID identifies the relationship's starting node.
	startID graph.ID

	// endID identifies the relationship's ending node.
	endID graph.ID

	// kind identifies the relationship kind independently of its property bag.
	kind string
}

// newRelationshipCreateBatchBuilder allocates a conflict index and column buffers for size relationship inputs.
func newRelationshipCreateBatchBuilder(size int) *relationshipCreateBatchBuilder {
	return &relationshipCreateBatchBuilder{
		keyToPropertiesIndex:    map[relationshipCreateKey]int{},
		relationshipUpdateBatch: newRelationshipCreateBatch(size),
	}
}

// Build finishes property encoding for the coalesced relationship identities.
func (s *relationshipCreateBatchBuilder) Build() (*relationshipCreateBatch, error) {
	if err := s.relationshipUpdateBatch.EncodeProperties(s.edgePropertiesBatch); err != nil {
		return nil, err
	}

	return s.relationshipUpdateBatch, nil
}

// Add coalesces edge into the relationship batch, merging properties when its endpoints and kind repeat.
func (s *relationshipCreateBatchBuilder) Add(ctx context.Context, kindMapper KindMapper, edge *graph.Relationship) error {
	key := relationshipCreateKey{
		startID: edge.StartID,
		endID:   edge.EndID,
		kind:    edge.Kind.String(),
	}

	if existingPropertiesIdx, hasExisting := s.keyToPropertiesIndex[key]; hasExisting {
		s.edgePropertiesBatch[existingPropertiesIdx].Merge(edge.Properties)
	} else {
		var (
			startID        = edge.StartID.Uint64()
			endID          = edge.EndID.Uint64()
			edgeProperties = edge.Properties.Clone()
		)

		if edgeKindID, err := kindMapper.MapKind(ctx, edge.Kind); err != nil {
			return err
		} else {
			s.relationshipUpdateBatch.Add(startID, endID, edgeKindID)
		}

		s.keyToPropertiesIndex[key] = len(s.edgePropertiesBatch)
		s.edgePropertiesBatch = append(s.edgePropertiesBatch, edgeProperties)
	}

	return nil
}

// flushRelationshipCreateBuffer coalesces duplicate keys, inserts the resulting relationships, and clears the input buffer.
func (s *batchWriter) flushRelationshipCreateBuffer() error {
	if err := s.prepareMutation(); err != nil {
		return err
	}

	batchBuilder := newRelationshipCreateBatchBuilder(len(s.relationshipCreateBuffer))

	for _, nextRel := range s.relationshipCreateBuffer {
		if s.durableEndpoints {
			if _, err := s.execution.Kinds.AssertKinds(s.execution.Context, graph.Kinds{nextRel.Kind}); err != nil {
				return err
			}
		}
		if err := batchBuilder.Add(s.execution.Context, s.execution.Kinds, nextRel); err != nil {
			return err
		}
	}

	if createBatch, err := batchBuilder.Build(); err != nil {
		return err
	} else if graphTarget, err := s.execution.ResolveGraph(); err != nil {
		return err
	} else if _, err := s.sql().Exec(s.execution.Context, createEdgeBatchStatement, graphTarget.ID, createBatch.startIDs, createBatch.endIDs, createBatch.edgeKindIDs, createBatch.edgePropertyBags); err != nil {
		return err
	}

	s.relationshipCreateBuffer = s.relationshipCreateBuffer[:0]
	return nil
}

// tryFlush writes any mutation buffer whose length exceeds batchWriteSize.
func (s *MutationBatch) tryFlush(batchWriteSize int) (flushErr error) {
	defer func() {
		if flushErr != nil {
			s.pendingError = flushErr
		}
	}()

	if err := s.usable(); err != nil {
		return err
	}

	// A committed edge must have durable endpoints. Flush pending node creates
	// before an edge unit, even when the node buffer has not reached its own cap.
	if s.durableEndpoints && len(s.nodeCreateBuffer) > 0 && (len(s.relationshipCreateBuffer) > batchWriteSize || len(s.relationshipUpdateByBuffer) > batchWriteSize) {
		if err := s.flushNodeCreateBuffer(); err != nil {
			return err
		}
	}

	if len(s.nodeUpdateByBuffer) > batchWriteSize {
		if err := s.tryFlushNodeUpdateByBuffer(); err != nil {
			return err
		}
	}

	if len(s.nodeUpdateBuffer) > batchWriteSize {
		if err := s.tryFlushNodeUpdateBuffer(); err != nil {
			return err
		}
	}

	if len(s.relationshipUpdateByBuffer) > batchWriteSize {
		if err := s.tryFlushRelationshipUpdateByBuffer(); err != nil {
			return err
		}
	}

	if len(s.relationshipCreateBuffer) > batchWriteSize {
		if err := s.flushRelationshipCreateBuffer(); err != nil {
			return err
		}
	}

	if len(s.nodeCreateBuffer) > batchWriteSize {
		if err := s.flushNodeCreateBuffer(); err != nil {
			return err
		}
	}

	if len(s.nodeDeletionBuffer) > batchWriteSize {
		if err := s.flushNodeDeleteBuffer(); err != nil {
			return err
		}
	}

	if len(s.relationshipDeletionBuffer) > batchWriteSize {
		if err := s.flushRelationshipDeleteBuffer(); err != nil {
			return err
		}
	}

	return nil
}

// CreateRelationship buffers an endpoint-and-kind upsert for the next flush.
func (s *MutationBatch) CreateRelationship(relationship *graph.Relationship) error {
	if err := s.usable(); err != nil {
		return err
	}

	s.relationshipCreateBuffer = append(s.relationshipCreateBuffer, relationship)
	return s.tryFlush(s.batchWriteSize)
}

// CreateRelationshipByIDs retains the deprecated endpoint-based relationship entry point.
func (s *MutationBatch) CreateRelationshipByIDs(startNodeID, endNodeID graph.ID, kind graph.Kind, properties *graph.Properties) error {
	return s.CreateRelationship(&graph.Relationship{
		StartID:    startNodeID,
		EndID:      endNodeID,
		Kind:       kind,
		Properties: properties,
	})
}

// UpdateRelationshipBy buffers relationship and prerequisite-node identity upserts.
func (s *MutationBatch) UpdateRelationshipBy(update graph.RelationshipUpdate) error {
	if err := s.usable(); err != nil {
		return err
	}

	s.relationshipUpdateByBuffer = append(s.relationshipUpdateByBuffer, update)
	return s.tryFlush(s.batchWriteSize)
}

// DeleteNode buffers an ID-addressed node deletion.
func (s *MutationBatch) DeleteNode(id graph.ID) error {
	if err := s.usable(); err != nil {
		return err
	}

	s.nodeDeletionBuffer = append(s.nodeDeletionBuffer, id)
	return s.tryFlush(s.batchWriteSize)
}

// DeleteRelationship buffers an ID-addressed relationship deletion.
func (s *MutationBatch) DeleteRelationship(id graph.ID) error {
	if err := s.usable(); err != nil {
		return err
	}

	s.relationshipDeletionBuffer = append(s.relationshipDeletionBuffer, id)
	return s.tryFlush(s.batchWriteSize)
}

// Append encodes one node's kind and property deltas into a COPY staging row.
func (s *LargeNodeUpdateRows) Append(ctx context.Context, node *graph.Node, schemaManager *SchemaManager, kindIDEncoder Int2ArrayEncoder) error {
	return s.appendWithMapper(ctx, node, schemaManager, kindIDEncoder)
}

// AppendAll encodes the supplied nodes into COPY staging rows in input order.
func (s *LargeNodeUpdateRows) AppendAll(ctx context.Context, nodes []*graph.Node, schemaManager *SchemaManager, kindIDEncoder Int2ArrayEncoder) error {
	return s.appendAllWithMapper(ctx, nodes, schemaManager, kindIDEncoder)
}

// Append binds one node's ID, kind changes and property changes for UPDATE.
func (s *NodeUpdateParameters) Append(ctx context.Context, node *graph.Node, schemaManager *SchemaManager, kindIDEncoder Int2ArrayEncoder) error {
	return s.appendWithMapper(ctx, node, schemaManager, kindIDEncoder)
}

// AppendAll binds each supplied node's ID and deltas for a bulk UPDATE.
func (s *NodeUpdateParameters) AppendAll(ctx context.Context, nodes []*graph.Node, schemaManager *SchemaManager, kindIDEncoder Int2ArrayEncoder) error {
	return s.appendAllWithMapper(ctx, nodes, schemaManager, kindIDEncoder)
}

// Append binds a node identity upsert and retains its resolved-ID destination.
func (s *NodeUpsertParameters) Append(ctx context.Context, update *sql.NodeUpdate, schemaManager *SchemaManager, kindIDEncoder Int2ArrayEncoder) error {
	return s.appendWithMapper(ctx, update, schemaManager, kindIDEncoder)
}

// AppendAll binds the validated node upserts and their parallel ID destinations.
func (s *NodeUpsertParameters) AppendAll(ctx context.Context, updates *sql.NodeUpdateBatch, schemaManager *SchemaManager, kindIDEncoder Int2ArrayEncoder) error {
	return s.appendAllWithMapper(ctx, updates, schemaManager, kindIDEncoder)
}

// Append binds a relationship's resolved endpoints, kind and properties.
func (s *RelationshipUpdateByParameters) Append(ctx context.Context, update *sql.RelationshipUpdate, schemaManager *SchemaManager) error {
	return s.appendWithMapper(ctx, update, schemaManager)
}

// AppendAll binds all validated relationship upserts after their endpoints resolve.
func (s *RelationshipUpdateByParameters) AppendAll(ctx context.Context, updates *sql.RelationshipUpdateBatch, schemaManager *SchemaManager) error {
	return s.appendAllWithMapper(ctx, updates, schemaManager)
}

// usable retains the first failure and prevents execution after buffer disposal.
func (s *MutationBatch) usable() error {
	if s.pendingError != nil {
		return s.pendingError
	}
	if s.closed {
		return ErrSQLSessionFinished
	}

	return s.ctx.Err()
}

// mutate runs one nonempty operation and retains failures, including post-commit publication errors.
func (s *MutationBatch) mutate(work func(*batchWriter) error) error {
	if err := s.usable(); err != nil {
		return err
	}

	err := s.run(s.ctx, s.target, func(execution BatchExecution) error {
		return work(&batchWriter{
			MutationBatch: s,
			execution:     execution,
		})
	})
	if err != nil {
		s.pendingError = err
	}

	return err
}

// WithGraph flushes the old graph before retaining a lazy target for subsequent units.
func (s *MutationBatch) WithGraph(target graph.Graph) graph.Batch {
	if s.usable() != nil {
		return s
	}
	if s.flushOnSwitch {
		if err := s.Commit(); err != nil {
			return s
		}
	}

	ownedTarget := target
	s.target = &ownedTarget
	return s
}

// Commit flushes pending buffers; the runner owns each actual SQL completion.
func (s *MutationBatch) Commit() error {
	return s.tryFlush(0)
}

// Close discards unflushed values and expires retained builders without acquiring a SQL unit.
func (s *MutationBatch) Close() {
	s.closed = true
	s.nodeDeletionBuffer = nil
	s.relationshipDeletionBuffer = nil
	s.nodeCreateBuffer = nil
	s.nodeUpdateBuffer = nil
	s.nodeUpdateByBuffer = nil
	s.relationshipCreateBuffer = nil
	s.relationshipUpdateByBuffer = nil
}

// immediate binds building, result consumption and close to one actual mutation unit.
func (s *MutationBatch) immediate() liveQuery {
	var execute func(*cypher.RegularQuery) graph.Result
	return newSuppliedLiveQuery(s.ctx, func(syntax *cypher.RegularQuery) graph.Result {
		return execute(syntax)
	}, func(work func() error) error {
		return s.mutate(func(writer *batchWriter) error {
			execute = writer.execution.QueryAST
			defer func() { execute = nil }()

			return work()
		})
	})
}

// Nodes constructs a lazy builder whose execution remains inside this batch's runner.
func (s *MutationBatch) Nodes() graph.NodeQuery {
	return &nodeQuery{
		liveQuery: s.immediate(),
	}
}

// Relationships constructs a lazy edge builder retaining this batch's runner and lifetime.
func (s *MutationBatch) Relationships() graph.RelationshipQuery {
	return &relationshipQuery{
		liveQuery: s.immediate(),
	}
}

// CreateNodes returns input-ordered generated IDs only after the caller confirms unit success.
func (s *MutationBatch) CreateNodes(nodes []*graph.Node) ([]graph.ID, error) {
	if err := s.usable(); err != nil {
		return nil, err
	}
	if len(nodes) == 0 {
		return nil, nil
	}

	var ids []graph.ID
	if err := s.mutate(func(writer *batchWriter) error {
		var err error
		ids, err = writer.createNodes(nodes)
		return err
	}); err != nil {
		return nil, err
	}

	return ids, nil
}

// Exec forwards a statement without owning transaction control.
func (s batchSQLCallbacks) Exec(ctx context.Context, statement string, args ...any) (pgconn.CommandTag, error) {
	return s.execution.ExecSQL(ctx, statement, args...)
}

// Query forwards row execution to the current SQL owner.
func (s batchSQLCallbacks) Query(ctx context.Context, statement string, args ...any) (pgx.Rows, error) {
	return s.execution.QuerySQL(ctx, statement, args...)
}

// sql binds the SQL algorithms to the current caller's execution.
func (s *batchWriter) sql() batchSQL {
	return batchSQLCallbacks{
		execution: s.execution,
	}
}

// prepareMutation services kind metadata and lazy graph lookup before encoding bindings.
func (s *batchWriter) prepareMutation() error {
	_, err := s.execution.ResolveGraph()
	return err
}

// atomically retains native legacy private transactions while external execution stays in its unit.
func (s *batchWriter) atomically(work func(*batchWriter) error) error {
	if s.execution.atomic == nil {
		return work(s)
	}

	return s.execution.atomic(func(execution BatchExecution) error {
		return work(&batchWriter{
			MutationBatch: s.MutationBatch,
			execution:     execution,
		})
	})
}

// largeUpdate dispatches one actual buffer operation through the caller-owned unit.
func (s *MutationBatch) largeUpdate(nodes []*graph.Node) error {
	return s.mutate(func(writer *batchWriter) error { return writer.largeUpdate(nodes) })
}

// flushNodeDeleteBuffer dispatches one actual buffer operation through the caller-owned unit.
func (s *MutationBatch) flushNodeDeleteBuffer() error {
	return s.mutate(func(writer *batchWriter) error { return writer.flushNodeDeleteBuffer() })
}

// flushRelationshipDeleteBuffer dispatches one actual buffer operation through the caller-owned unit.
func (s *MutationBatch) flushRelationshipDeleteBuffer() error {
	return s.mutate(func(writer *batchWriter) error { return writer.flushRelationshipDeleteBuffer() })
}

// flushNodeCreateBuffer dispatches one actual buffer operation through the caller-owned unit.
func (s *MutationBatch) flushNodeCreateBuffer() error {
	return s.mutate(func(writer *batchWriter) error { return writer.flushNodeCreateBuffer() })
}

// flushNodeUpsertBatch dispatches one actual buffer operation through the caller-owned unit.
func (s *MutationBatch) flushNodeUpsertBatch(updates *sql.NodeUpdateBatch) error {
	return s.mutate(func(writer *batchWriter) error { return writer.flushNodeUpsertBatch(updates) })
}

// flushNodeUpdateBatch dispatches one actual buffer operation through the caller-owned unit.
func (s *MutationBatch) flushNodeUpdateBatch(nodes []*graph.Node) error {
	return s.mutate(func(writer *batchWriter) error { return writer.flushNodeUpdateBatch(nodes) })
}

// flushRelationshipUpdateByBuffer dispatches one actual buffer operation through the caller-owned unit.
func (s *MutationBatch) flushRelationshipUpdateByBuffer(updates *sql.RelationshipUpdateBatch) error {
	return s.mutate(func(writer *batchWriter) error { return writer.flushRelationshipUpdateByBuffer(updates) })
}

// flushRelationshipCreateBuffer dispatches one actual buffer operation through the caller-owned unit.
func (s *MutationBatch) flushRelationshipCreateBuffer() error {
	return s.mutate(func(writer *batchWriter) error { return writer.flushRelationshipCreateBuffer() })
}
