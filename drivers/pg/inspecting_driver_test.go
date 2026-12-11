package pg

import (
	"context"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/require"
)

// recordingDriver captures every operation an inspectingDriver forwards.
type recordingDriver struct {
	// execCalls counts Exec calls forwarded through the recording driver.
	execCalls int

	// queryCalls counts Query calls forwarded through the recording driver.
	queryCalls int

	// rowCalls counts QueryRow calls forwarded through the recording driver.
	rowCalls int

	// batchCalls counts SendBatch calls forwarded through the recording driver.
	batchCalls int

	// lastBatch retains the most recent batch handed to SendBatch.
	lastBatch *pgx.Batch

	// failQueries flags query calls to fail; reserved for error-path tests.
	failQueries bool
}

// Exec counts one forwarded Exec call and reports success without touching a database.
func (s *recordingDriver) Exec(ctx context.Context, sql string, arguments ...any) (pgconn.CommandTag, error) {
	s.execCalls++
	return pgconn.CommandTag{}, nil
}

// Query counts one forwarded Query call and reports empty results without touching a database.
func (s *recordingDriver) Query(ctx context.Context, sql string, arguments ...any) (pgx.Rows, error) {
	s.queryCalls++
	return nil, nil
}

// QueryRow counts one forwarded QueryRow call and returns a nil row without touching a database.
func (s *recordingDriver) QueryRow(ctx context.Context, sql string, arguments ...any) pgx.Row {
	s.rowCalls++
	return nil
}

// SendBatch counts one forwarded batch call, retains batch for inspection,
// and returns nil results without touching a database.
func (s *recordingDriver) SendBatch(ctx context.Context, batch *pgx.Batch) pgx.BatchResults {
	s.batchCalls++
	s.lastBatch = batch
	return nil
}

// TestInspectingDriverSendBatchForwardsQueuedStatements checks that pipelined
// hydration preserves queued statement order in a single forwarded batch.
func TestInspectingDriverSendBatchForwardsQueuedStatements(t *testing.T) {
	upstream := &recordingDriver{}
	wrapped := inspectingDriver{
		upstreamDriver: upstream,
	}

	batch := &pgx.Batch{}
	batch.Queue("select n.id", int32(1), []int64{1, 2})
	batch.Queue("select e.id", int32(1), []int64{1}, []int64{2}, []int16{1})

	results := wrapped.SendBatch(context.Background(), batch)

	require.Nil(t, results)
	require.Equal(t, 1, upstream.batchCalls)
	require.Equal(t, 0, upstream.queryCalls)
	require.Equal(t, 0, upstream.rowCalls)
	require.Equal(t, 0, upstream.execCalls)
	require.Same(t, batch, upstream.lastBatch)
	require.Len(t, upstream.lastBatch.QueuedQueries, 2)
	require.Equal(t, "select n.id", upstream.lastBatch.QueuedQueries[0].SQL)
	require.Equal(t, "select e.id", upstream.lastBatch.QueuedQueries[1].SQL)
}
