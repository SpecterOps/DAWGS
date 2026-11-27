// Copyright 2026 Specter Ops, Inc.
// SPDX-License-Identifier: Apache-2.0

package dawgs_test

import (
	"testing"

	"github.com/specterops/dawgs"
	_ "github.com/specterops/dawgs/drivers/pg"
	"github.com/stretchr/testify/require"
)

// TestOpenRequiresEnterpriseRegistration exercises a consumer linked only to community PostgreSQL.
func TestOpenRequiresEnterpriseRegistration(t *testing.T) {
	const enterpriseDriver = "epg"

	database, err := dawgs.Open(t.Context(), enterpriseDriver, dawgs.Config{})
	require.ErrorIs(t, err, dawgs.ErrDriverMissing)
	require.Nil(t, database)
}
