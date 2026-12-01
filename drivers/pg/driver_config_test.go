package pg

import (
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/specterops/dawgs/graph"
	"github.com/stretchr/testify/require"
)

// TestResolveTransactionConfigOwnsFinalReplacement protects replaced configuration from operation-local enforcement.
func TestResolveTransactionConfigOwnsFinalReplacement(t *testing.T) {
	replacement := &Config{
		Options: pgx.TxOptions{
			IsoLevel: pgx.Serializable,
		},
		QueryExecMode:      pgx.QueryExecModeSimpleProtocol,
		QueryResultFormats: pgx.QueryResultFormats{pgx.BinaryFormatCode},
	}
	config, err := renderConfig(defaultBatchWriteSize, readOnlyTxOptions, []graph.TransactionOption{
		func(options *graph.TransactionConfig) { options.DriverConfig = replacement },
	})
	require.NoError(t, err)
	require.Equal(t, pgx.Serializable, config.Options.IsoLevel)
	require.Equal(t, pgx.QueryExecModeSimpleProtocol, config.QueryExecMode)

	config.QueryResultFormats[0] = pgx.TextFormatCode
	config.Options.AccessMode = pgx.ReadOnly
	require.Equal(t, pgx.QueryResultFormats{pgx.BinaryFormatCode}, replacement.QueryResultFormats)
	require.Empty(t, replacement.Options.AccessMode)
}

// TestResolveTransactionConfigRejectsInvalidValues covers nil, typed nil, and foreign replacements in both entry points.
func TestResolveTransactionConfigRejectsInvalidValues(t *testing.T) {
	for _, invalid := range []any{nil, (*Config)(nil), "foreign", Config{}} {
		config, err := ResolveTransactionConfig(invalid)
		require.Error(t, err)
		require.Equal(t, Config{}, config)

		rendered, err := renderConfig(defaultBatchWriteSize, readOnlyTxOptions, []graph.TransactionOption{
			func(options *graph.TransactionConfig) { options.DriverConfig = invalid },
		})
		require.Error(t, err)
		require.Nil(t, rendered)
	}
}
