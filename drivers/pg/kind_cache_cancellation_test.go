package pg

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
)

// refreshCancellationContext cancels immediately after sampling the waiter's precheck.
type refreshCancellationContext struct {
	// Context supplies the underlying cancellation signal and request values.
	context.Context

	// cancel closes the underlying signal after its current error was sampled.
	cancel context.CancelFunc
}

// Err models cancellation between the refresh precheck and its admission select.
func (s refreshCancellationContext) Err() error {
	err := s.Context.Err()
	s.cancel()

	return err
}

// TestKindCacheRefreshCancellationPreservesHolder rejects both canceled waiter phases without stealing ownership.
func TestKindCacheRefreshCancellationPreservesHolder(t *testing.T) {
	for _, canceledBeforeCheck := range []bool{false, true} {
		var (
			cache       = newKindCache()
			ctx, cancel = context.WithCancel(t.Context())
		)
		defer cancel()

		require.NoError(t, cache.lockRefresh(t.Context()))
		defer cache.unlockRefresh()

		before := cache.current.Load()
		if canceledBeforeCheck {
			cancel()
		}

		err := cache.lockRefresh(refreshCancellationContext{
			Context: ctx,
			cancel:  cancel,
		})
		require.ErrorIs(t, err, context.Canceled)
		require.Len(t, cache.refresh, 1)
		require.Same(t, before, cache.current.Load())
		require.True(t, cache.pending())
	}
}
