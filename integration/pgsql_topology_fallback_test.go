//go:build manual_integration

package integration

import "testing"

// TestPostgreSQLTopologyFallbackCompilerModes replays typed shortest-path and paging fixtures through both PostgreSQL compiler modes.
func TestPostgreSQLTopologyFallbackCompilerModes(t *testing.T) {
	runPostgreSQLTemplateCompilerModes(t, "topology_fallback_shapes")
}
