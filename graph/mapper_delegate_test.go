package graph_test

import (
	"testing"

	"github.com/specterops/dawgs/graph"
	"github.com/stretchr/testify/require"
)

// TestDelegatingValueMapperControlsScalarFallback prevents a lifetime guard from being bypassed.
func TestDelegatingValueMapperControlsScalarFallback(t *testing.T) {
	var (
		active  = true
		base    = graph.NewValueMapper()
		guarded = graph.NewDelegatingValueMapper(func(source, target any) bool {
			return active && base.Map(source, target)
		})

		value int64
	)
	require.True(t, guarded.Map(int64(7), &value))
	require.EqualValues(t, 7, value)
	active = false
	require.False(t, guarded.Map(int64(9), &value))
	require.EqualValues(t, 7, value)
	require.False(t, guarded.MapAll([]any{int64(9)}, []any{&value}))
}
