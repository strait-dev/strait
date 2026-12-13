//go:build integration

package store_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"strait/internal/store"
)

// The probe must see a table grant and a grant on a single column: either lets
// the role rewrite history.
func TestIntegration_AuditEventsDMLRestricted_DetectsUnsafeColumnUpdateGrant(t *testing.T) {
	ctx := context.Background()

	require.True(t, auditDMLRestrictedAsAppRole(t, ctx, ""))
	require.False(t, auditDMLRestrictedAsAppRole(t, ctx, "GRANT UPDATE (data) ON record_entries TO strait_app"))
	require.False(t, auditDMLRestrictedAsAppRole(t, ctx, "GRANT DELETE ON record_entries TO strait_app"))
}

func auditDMLRestrictedAsAppRole(t *testing.T, ctx context.Context, extraGrant string) bool {
	t.Helper()

	tx, err := testDB.Pool.Begin(ctx)
	require.NoError(t, err)
	defer func() {
		if err := tx.Rollback(ctx); err != nil {
			t.Logf("rollback audit privilege test tx: %v", err)
		}
	}()

	stmts := []string{"SELECT record_restrict_role('strait_app')"}
	if extraGrant != "" {
		stmts = append(stmts, extraGrant)
	}
	stmts = append(stmts, "SET LOCAL ROLE strait_app")
	for _, stmt := range stmts {
		_, err := tx.Exec(ctx, stmt)
		require.NoError(t, err, stmt)
	}

	got, err := store.New(tx).AuditEventsDMLRestricted(ctx)
	require.NoError(t, err)
	return got
}
