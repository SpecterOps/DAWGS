package graph_test

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/specterops/dawgs/graph"
	"github.com/stretchr/testify/require"
)

const (
	// cursorCloseObservationWindow detects close returning while its decoder is blocked.
	cursorCloseObservationWindow = 10 * time.Millisecond

	// cursorProducerJoinTimeout bounds the test's wait for a stopped producer.
	cursorProducerJoinTimeout = 2 * time.Second
)

// cursorJoinResult signals result release while its decoder remains independently blocked.
type cursorJoinResult struct {
	// Result supplies unused graph-result operations.
	graph.Result

	// closed reports the first resource-release request.
	closed chan struct{}

	// once makes resource release idempotent.
	once sync.Once
}

// Next supplies a row whose decoder is controlled by the test.
func (s *cursorJoinResult) Next() bool { return true }

// Close signals resource release without completing the blocked decoder.
func (s *cursorJoinResult) Close() { s.once.Do(func() { close(s.closed) }) }

// TestResultIteratorCloseWaitsForProducer prevents a cursor decoder from escaping its delegate.
func TestResultIteratorCloseWaitsForProducer(t *testing.T) {
	var (
		result = &cursorJoinResult{
			Result: graph.NewErrorResult(nil),
			closed: make(chan struct{}),
		}
		entered  = make(chan struct{})
		release  = make(chan struct{})
		finished atomic.Bool
	)
	cursor := graph.NewResultIterator(context.Background(), result, func(graph.Result) (int, error) {
		close(entered)
		<-release
		finished.Store(true)
		return 1, nil
	})
	<-entered
	closed := make(chan struct{})
	go func() {
		cursor.Close()
		close(closed)
	}()
	<-result.closed
	select {
	case <-closed:
		t.Fatal("Close returned while the decoder still owned its row")

	case <-time.After(cursorCloseObservationWindow):
	}
	close(release)
	select {
	case <-closed:

	case <-time.After(cursorProducerJoinTimeout):
		t.Fatal("Close did not join the stopped producer")
	}
	require.True(t, finished.Load())
	require.ErrorIs(t, cursor.Error(), graph.ErrContextTimedOut)

	cursor.Close()
}
