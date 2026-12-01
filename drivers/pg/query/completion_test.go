package query

import (
	"errors"
	"testing"

	"github.com/specterops/dawgs/graph"
	"github.com/stretchr/testify/require"
)

// completionErrorResult models a DDL failure delivered only while draining command completion.
type completionErrorResult struct {
	// Result leaves unrelated row operations unavailable to this command-only control.
	graph.Result

	// failure becomes observable after Close drains the command response.
	failure error

	// closed records actual command completion.
	closed bool
}

// Close makes a delayed command failure available without replaying the command.
func (s *completionErrorResult) Close() { s.closed = true }

// Error preserves the distinction between query submission and command completion.
func (s *completionErrorResult) Error() error {
	if s.closed {
		return s.failure
	}

	return nil
}

// completionErrorExecutor returns the command stream without interpreting its completion.
type completionErrorExecutor struct {
	// result retains the command response whose late failure must reach the caller.
	result graph.Result
}

// Raw transfers the delayed result to the shared metadata command executor.
func (s completionErrorExecutor) Raw(string, map[string]any) graph.Result { return s.result }

// TestSchemaCommandCompletionError prevents a later aborted-transaction error from hiding the original DDL failure.
func TestSchemaCommandCompletionError(t *testing.T) {
	result := &completionErrorResult{
		failure: errors.New("schema command completion failed"),
	}
	require.ErrorIs(t, OnExecutor(completionErrorExecutor{
		result: result,
	}).CreateSchema(), result.failure)
	require.True(t, result.closed)
}
