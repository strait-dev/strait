//go:build integration

package workers

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/store"
	"strait/internal/testutil"
)

// TestIntegration_WRK164_TheKeyIsReadInItsOwnProject runs the database read a
// stream makes after a gap: a live key stays, a revoked or foreign one does not.
func TestIntegration_WRK164_TheKeyIsReadInItsOwnProject(t *testing.T) {
	ctx := t.Context()
	env := cleanIntegrationEnv(t, ctx)
	q := store.New(env.DB.Pool)
	project, other, keyID := testutil.ID("wrk164-project"), testutil.ID("wrk164-other"), testutil.ID("wrk164-key")
	seedGRPCAPIKeyWithExpiry(t, ctx, q, project, keyID, "strait_wrk164", nil)
	service := &workerService{queries: q}

	key, err := service.checkAPIKey(ctx, project, keyID)
	require.NoError(t, err)
	assert.Equal(t, keyID, key.ID)

	_, err = service.checkAPIKey(ctx, other, keyID)
	require.ErrorIs(t, err, errAPIKeyRevoked, "WRK-164: a key of another project does not keep a stream")

	require.NoError(t, q.RevokeAPIKey(ctx, mustAccessScope(t, project), keyID))
	_, err = service.checkAPIKey(ctx, project, keyID)
	require.ErrorIs(t, err, errAPIKeyRevoked, "WRK-164: a revocation published during a gap")
}
