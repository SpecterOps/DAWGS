package pg

import (
	"errors"
	"fmt"
	"slices"
)

// ResolveTransactionConfig validates the final graph.TransactionConfig.DriverConfig
// and returns an owned PostgreSQL configuration. Nil, typed nil, and foreign
// configurations are rejected. The result-format slice is copied so per-operation
// enforcement does not mutate configuration shared by callers.
func ResolveTransactionConfig(driverConfig any) (Config, error) {
	if driverConfig == nil {
		return Config{}, errors.New("driver config is nil")
	}

	if config, ok := driverConfig.(*Config); !ok {
		return Config{}, fmt.Errorf("invalid driver config type %T", driverConfig)
	} else if config == nil {
		return Config{}, errors.New("driver config is nil")
	} else {
		ownedConfig := *config
		ownedConfig.QueryResultFormats = slices.Clone(config.QueryResultFormats)
		return ownedConfig, nil
	}
}
