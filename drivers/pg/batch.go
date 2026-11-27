package pg

import (
	"context"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/specterops/dawgs/cypher/models/cypher"
	"github.com/specterops/dawgs/drivers/pg/model"
	"github.com/specterops/dawgs/graph"
)

// batch binds shared mutation buffers to the native PostgreSQL execution lifecycle.
type batch struct {
	// MutationBatch supplies shared buffering, SQL mechanics and lazy builders.
	*MutationBatch

	// innerTransaction retains the native session, metadata and graph selection.
	innerTransaction *transaction
}

// newBatch opens the native wrapper while leaving buffering and SQL mechanics shared.
func newBatch(ctx context.Context, conn *pgxpool.Conn, schemaManager *SchemaManager, cfg *Config) (*batch, error) {
	if tx, err := newTransactionWrapper(ctx, conn, schemaManager, cfg, false); err != nil {
		return nil, err
	} else {
		instance := &batch{
			innerTransaction: tx,
		}
		instance.MutationBatch = NewMutationBatch(ctx, graph.BatchConfig{
			BatchSize: cfg.BatchWriteSize,
		}, instance.runBufferMutation)
		instance.flushOnSwitch = false
		instance.durableEndpoints = false

		return instance, nil
	}
}

// runBufferMutation retains the native policy and applies graph selection before SQL.
func (s *batch) runBufferMutation(_ context.Context, target *graph.Graph, work func(BatchExecution) error) error {
	if target != nil {
		s.innerTransaction.WithGraph(*target)
	}

	execution := s.bufferExecution(s.innerTransaction.driver(), s.innerTransaction.conn.Conn().CopyFrom)
	execution.atomic = s.runPrivateBufferSQL

	return work(execution)
}

// resolveBufferGraph preserves metadata servicing before bulk graph resolution.
func (s *batch) resolveBufferGraph() (model.Graph, error) {
	if err := s.innerTransaction.serviceKinds(); err != nil {
		return model.Graph{}, err
	}

	return s.innerTransaction.getTargetGraph()
}

// bufferExecution borrows the native SQL owner without moving completion into buffers.
func (s *batch) bufferExecution(executor batchSQL, copyFrom func(context.Context, pgx.Identifier, []string, pgx.CopyFromSource) (int64, error)) BatchExecution {
	return BatchExecution{
		Context:      s.innerTransaction.ctx,
		Kinds:        s.innerTransaction.kindMapper,
		ResolveGraph: s.resolveBufferGraph,
		ExecSQL:      executor.Exec,
		QuerySQL:     executor.Query,
		CopyFrom:     copyFrom,
		QueryAST: func(syntax *cypher.RegularQuery) graph.Result {
			return s.innerTransaction.executeBuilderQuery(syntax, s.innerTransaction.targetGraphID, false).result
		},
	}
}

// runPrivateBufferSQL preserves legacy bulk atomicity after metadata has been prepared.
// Enterprise consumers never use this callback; their runner already owns SQL.
func (s *batch) runPrivateBufferSQL(work func(BatchExecution) error) error {
	if tx, err := s.innerTransaction.conn.Begin(s.innerTransaction.ctx); err != nil {
		return err
	} else {
		defer func() { _ = tx.Rollback(s.innerTransaction.ctx) }()

		if err := work(s.bufferExecution(tx, tx.CopyFrom)); err != nil {
			return err
		}

		return tx.Commit(s.innerTransaction.ctx)
	}
}

// WithGraph retains the native wrapper after shared graph-switch buffering.
func (s *batch) WithGraph(target graph.Graph) graph.Batch {
	s.MutationBatch.WithGraph(target)
	return s
}

// Commit flushes shared buffers before completing the native wrapper.
func (s *batch) Commit() error {
	if err := s.MutationBatch.Commit(); err != nil {
		return err
	}

	return s.innerTransaction.Commit()
}

// Close discards buffers and releases the native transaction's resources.
func (s *batch) Close() {
	s.MutationBatch.Close()
	s.innerTransaction.Close()
}
