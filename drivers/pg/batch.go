package pg

import (
	"context"

	"github.com/jackc/pgx/v5/pgxpool"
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
		instance.durableEndpoints = false

		return instance, nil
	}
}

// runBufferMutation borrows the native connection and its current graph selection.
func (s *batch) runBufferMutation(ctx context.Context, _ *graph.Graph, work func(BatchExecution) error) error {
	owner := s.innerTransaction
	executor := owner.driver()
	return work(BatchExecution{
		Context: ctx,
		Kinds:   owner.kindMapper,
		ResolveGraph: func() (model.Graph, error) {
			if err := owner.serviceKinds(); err != nil {
				return model.Graph{}, err
			}
			return owner.getTargetGraph()
		},
		ExecSQL:  executor.Exec,
		QuerySQL: executor.Query,
		CopyFrom: owner.conn.Conn().CopyFrom,
		atomic:   s.runPrivateBufferSQL,
	})
}

// runPrivateBufferSQL preserves legacy bulk atomicity after metadata has been prepared.
// Enterprise consumers never use this callback; their runner already owns SQL.
func (s *batch) runPrivateBufferSQL(work func(BatchExecution) error) error {
	outer := s.innerTransaction
	tx, err := outer.conn.Begin(outer.ctx)
	if err != nil {
		return err
	}

	owner := &transaction{
		ctx:                outer.ctx,
		schemaManager:      outer.schemaManager,
		queryExecMode:      outer.queryExecMode,
		queryResultsFormat: outer.queryResultsFormat,
		tx:                 tx,
	}
	owner.kindMapper = &transactionKindMapper{
		source:   metadataTransaction{transaction: owner},
		snapshot: outer.kindMapper.base(),
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(outer.ctx), sqlSessionCleanupTimeout)
		defer cancel()
		_ = tx.Rollback(ctx)
		owner.completeKindMetadata(CommitRejected)
	}()

	if err := work(BatchExecution{
		Context:      outer.ctx,
		Kinds:        owner.kindMapper,
		ResolveGraph: outer.getTargetGraph,
		ExecSQL:      tx.Exec,
		QuerySQL:     tx.Query,
		CopyFrom:     tx.CopyFrom,
	}); err != nil {
		return err
	}
	return owner.Commit()
}

// WithGraph records each explicit selection once without flushing native buffers.
func (s *batch) WithGraph(target graph.Graph) graph.Batch {
	if s.usable() == nil {
		s.innerTransaction.WithGraph(target)
	}
	return s
}

// immediate uses native query dispatch and returns lookup errors to the builder.
func (s *batch) immediate() liveQuery {
	owner := s.innerTransaction
	builder := newLiveQuery(s.ctx, owner, owner.targetGraphID)
	builder.around = func(work func() error) error {
		if err := s.usable(); err != nil {
			return err
		}
		return work()
	}
	return builder
}

// Nodes constructs a lazy native builder using this batch's connection and graph.
func (s *batch) Nodes() graph.NodeQuery {
	return &nodeQuery{liveQuery: s.immediate()}
}

// Relationships retains native shortest-path dispatch and batch lifetime checks.
func (s *batch) Relationships() graph.RelationshipQuery {
	return &relationshipQuery{liveQuery: s.immediate()}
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
