package pg

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/specterops/dawgs/cypher/models/cypher"
	"github.com/specterops/dawgs/cypher/models/pgsql/translate"
	"github.com/specterops/dawgs/graph"
)

const (
	// multipartNameFormat isolates temporary relation names for each request sequence.
	multipartNameFormat = "__dawgs_multipart_%d_"

	// multipartTemporarySchema identifies session-local stage relations.
	multipartTemporarySchema = "pg_temp"

	// minimumMultipartStatements requires an intermediate stage and a final query.
	minimumMultipartStatements = 2

	// dropMultipartTablesQuery removes already-sanitized stage relation identifiers.
	dropMultipartTablesQuery = "drop table %s"
)

// SQLExecutor is the supplied SQL dependency needed by sequential Cypher writes.
// It owns no admission or completion policy; callers establish an explicit SQL unit.
type SQLExecutor interface {
	// ExecSQL executes a non-row statement through the caller's current SQL unit.
	ExecSQL(context.Context, string, ...any) (pgconn.CommandTag, error)

	// QuerySQL produces rows within that same SQL unit.
	QuerySQL(context.Context, string, ...any) (pgx.Rows, error)
}

// MultipartOptions retains request-local protocol options and temporary-name identity.
type MultipartOptions struct {
	// Sequence is unique among multipart requests on this session until SQL completes.
	Sequence uint64

	// QueryExecMode preserves simple protocol or uses uncached execution for temporary OIDs.
	QueryExecMode pgx.QueryExecMode

	// QueryResultFormats retains the caller's requested final-row wire formats.
	QueryResultFormats pgx.QueryResultFormats
}

// QueryNeedsStages identifies writes requiring sequential PostgreSQL snapshots:
// mutations before WITH, or a query part combining DELETE with other writes.
func QueryNeedsStages(query *cypher.RegularQuery) bool {
	if query == nil || query.SingleQuery == nil {
		return false
	}

	part := query.SingleQuery.SinglePartQuery
	if multipart := query.SingleQuery.MultiPartQuery; multipart != nil {
		for _, part := range multipart.Parts {
			if part != nil && len(part.UpdatingClauses) > 0 {
				return true
			}
		}
		part = multipart.SinglePartQuery
	}
	if part == nil {
		return false
	}

	hasDelete, hasWrite := false, false
	for _, expression := range part.UpdatingClauses {
		clause, ok := expression.(*cypher.UpdatingClause)
		if !ok || clause == nil {
			continue
		}
		switch clause.Clause.(type) {
		case *cypher.Delete:
			hasDelete = true

		case *cypher.Create, *cypher.Set, *cypher.Remove, *cypher.Merge:
			hasWrite = true
		}
	}

	return hasDelete && hasWrite
}

// transactionSQL adapts native SQL execution without exposing a private graph transaction.
type transactionSQL struct {
	// tx supplies native protocol execution and the already-established SQL unit.
	tx *transaction
}

// ExecSQL retains native inspected execution inside the existing SQL transaction.
func (s transactionSQL) ExecSQL(ctx context.Context, statement string, arguments ...any) (pgconn.CommandTag, error) {
	return s.tx.driver().Exec(ctx, statement, arguments...)
}

// QuerySQL retains native row execution inside the same SQL transaction.
func (s transactionSQL) QuerySQL(ctx context.Context, statement string, arguments ...any) (pgx.Rows, error) {
	return s.tx.driver().Query(ctx, statement, arguments...)
}

// multipartExecution retains a result alongside native profiling of actual work.
type multipartExecution struct {
	// result owns the final SQL rows and the staged temporary relations.
	result graph.Result

	// profile measures translation, formatting and initial dispatch separately.
	profile SQLGenerationProfile
}

// ExecuteMultipartQuery gives sequential mutations visibility of preceding stages.
// The caller owns the explicit SQL unit, kind view and final result lifetime;
// this function neither begins nor commits SQL. Temporary relations are dropped
// on result close or at SQL completion. A community SQL session retains stage
// and result failures for its commit decision. Custom executors must check and
// propagate result failures before completing their SQL unit.
func ExecuteMultipartQuery(ctx context.Context, executor SQLExecutor, syntax *cypher.RegularQuery, parameters map[string]any, graphID int32, mapper KindMapper, options MultipartOptions) graph.Result {
	var failed func(error)
	if session, ok := executor.(*pooledSQLSession); ok {
		failed = session.recordSQLFailure
	}
	return executeMultipartQuery(ctx, executor, syntax, parameters, graphID, mapper, options, failed).result
}

// executeMultipartQuery shares staged SQL, protocol and result cleanup with native execution.
// The caller's failure sink associates dispatched stages with their actual SQL owner.
func executeMultipartQuery(ctx context.Context, executor SQLExecutor, syntax *cypher.RegularQuery, parameters map[string]any, graphID int32, mapper KindMapper, options MultipartOptions, failed func(error)) (execution multipartExecution) {
	var (
		started          = time.Now()
		translation, err = translate.Translate(ctx, syntax, mapper, parameters, graphID)
	)
	execution.profile.Translate = time.Since(started)
	if err != nil {
		execution.result = graph.NewErrorResult(err)
		return
	}

	prefix := fmt.Sprintf(multipartNameFormat, options.Sequence)
	started = time.Now()
	statements, err := translate.TranslatedStatements(translation, prefix)
	execution.profile.Format = time.Since(started)
	if err != nil {
		execution.result = graph.NewErrorResult(err)
		return
	}
	if len(statements) != len(translation.Stages) || len(statements) < minimumMultipartStatements {
		execution.result = graph.NewErrorResult(fmt.Errorf("multipart write has no sequential execution plan"))
		return
	}

	started = time.Now()
	defer func() { execution.profile.Dispatch = time.Since(started) }()

	mode := pgx.QueryExecModeExec
	if options.QueryExecMode == pgx.QueryExecModeSimpleProtocol {
		mode = pgx.QueryExecModeSimpleProtocol
	}
	tables := make([]string, 0, len(statements)-1)
	for index, statement := range statements {
		bindings := make(map[string]any, len(translation.Parameters)+len(statement.Parameters))
		maps.Copy(bindings, translation.Parameters)
		maps.Copy(bindings, statement.Parameters)
		arguments := []any{mode}
		if index == len(statements)-1 {
			if mode == pgx.QueryExecModeExec && slices.Contains(options.QueryResultFormats, pgx.BinaryFormatCode) {
				// Describe uses the current temporary relation's OIDs and honors binary formats.
				arguments[0] = pgx.QueryExecModeDescribeExec
			}
			arguments = append(arguments, options.QueryResultFormats)
		}
		if len(bindings) > 0 {
			arguments = append(arguments, pgx.NamedArgs(bindings))
		}
		if index != len(statements)-1 {
			if _, err := executor.ExecSQL(ctx, statement.Statement, arguments...); err != nil {
				stageErr := fmt.Errorf("execute multipart stage %d: %w", index+1, err)
				if failed != nil {
					failed(stageErr)
				}
				execution.result = graph.NewErrorResult(stageErr)
				return
			}

			tables = append(tables, pgx.Identifier{multipartTemporarySchema, prefix + translation.Stages[index].Binding.String()}.Sanitize())
			continue
		}
		if rows, err := executor.QuerySQL(ctx, statement.Statement, arguments...); err != nil {
			stageErr := fmt.Errorf("execute final multipart stage: %w", err)
			if failed != nil {
				failed(stageErr)
			}
			execution.result = graph.NewErrorResult(stageErr)
			return
		} else {
			execution.result = &stagedQueryResult{
				Result:   NewResult(ctx, rows, mapper),
				ctx:      ctx,
				executor: executor,
				failed:   failed,
				tables:   tables,
			}
			return
		}
	}
	execution.result = graph.NewErrorResult(fmt.Errorf("multipart write has no final statement"))
	return
}

// queryMultipart retains native orchestration while sharing all sequential SQL mechanics.
func (s *transaction) queryMultipart(syntax *cypher.RegularQuery, parameters map[string]any, graphID int32, profile SQLGenerationProfile) graph.Result {
	completedProfile := profile
	defer func() { s.recordSQLGenerationProfile(completedProfile) }()

	s.invalidateTopologyRouteDecisions()
	if s.tx == nil {
		return graph.NewErrorResult(fmt.Errorf("multipart writes require an explicit PostgreSQL write transaction"))
	}

	s.multipartSequence++
	execution := executeMultipartQuery(s.ctx, transactionSQL{
		tx: s,
	}, syntax, parameters, graphID, s.kindMapper, MultipartOptions{
		Sequence:           s.multipartSequence,
		QueryExecMode:      s.queryExecMode,
		QueryResultFormats: s.queryResultsFormat,
	}, func(err error) { s.stagedError = err })
	completedProfile.Translate += execution.profile.Translate
	completedProfile.Format += execution.profile.Format
	completedProfile.Dispatch += execution.profile.Dispatch
	return execution.result
}

// stagedQueryResult owns temporary relations until its final row stream closes.
// ON COMMIT DROP additionally handles rollback, failed stages and cancellation.
type stagedQueryResult struct {
	// Result supplies the shared SQL decoder and final row stream.
	graph.Result

	// ctx bounds temporary-relation cleanup by the owning operation.
	ctx context.Context

	// executor removes temporary relations on the same supplied SQL unit.
	executor SQLExecutor

	// failed retains errors on the SQL owner without completing the unit.
	failed func(error)

	// tables retains sanitized identifiers generated by this request.
	tables []string

	// done makes cleanup idempotent across caller and owner close paths.
	done bool

	// err retains terminal row, scan or cleanup failure.
	err error
}

// recordFailure preserves the first result failure and informs the SQL owner.
func (s *stagedQueryResult) recordFailure(err error) {
	if err != nil && s.err == nil {
		s.err = err
		if s.failed != nil {
			s.failed(err)
		}
	}
}

// Next drops completed stage relations when the final result exhausts.
func (s *stagedQueryResult) Next() bool {
	if s.done {
		return false
	}
	if s.Result.Next() {
		return true
	}

	s.Close()
	return false
}

// Scan delegates to the same scanner as graph.ScanNextResult.
func (s *stagedQueryResult) Scan(targets ...any) error {
	return s.ScanResult(targets...)
}

// ScanResult retains decoding failures for the owning SQL unit.
func (s *stagedQueryResult) ScanResult(targets ...any) error {
	if err := s.Result.Scan(targets...); err != nil {
		s.recordFailure(err)
		return err
	}

	return nil
}

// Error returns the first retained stage/result error or the live stream error.
func (s *stagedQueryResult) Error() error {
	if s.err != nil {
		return s.err
	}
	return s.Result.Error()
}

// Close drains the final stream and removes staged relations still owned by the SQL unit.
func (s *stagedQueryResult) Close() {
	if s.done {
		return
	}
	s.done = true
	s.Result.Close()
	s.recordFailure(s.Result.Error())
	if s.err != nil || len(s.tables) == 0 {
		return
	}
	if session, ok := s.executor.(*pooledSQLSession); ok && session.committed && session.outcome == CommitSucceeded {
		// PostgreSQL has already removed the ON COMMIT DROP relations.
		return
	}
	_, err := s.executor.ExecSQL(s.ctx, fmt.Sprintf(dropMultipartTablesQuery, strings.Join(s.tables, ", ")))
	s.recordFailure(err)
}
