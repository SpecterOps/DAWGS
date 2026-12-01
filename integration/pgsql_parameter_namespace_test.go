//go:build manual_integration

package integration

import "testing"

// TestPostgreSQLParameterNamespaceCompilerModes reuses shared read and mutation assertions in both compiler modes.
func TestPostgreSQLParameterNamespaceCompilerModes(t *testing.T) {
	runPostgreSQLTemplateCompilerModes(t, "parameter_namespace_shapes")
}
