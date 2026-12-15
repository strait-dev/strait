//go:build integration

package store_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

func TestRegisterWorkerRefusesAnotherKeyForALiveWorker(t *testing.T) {
	ctx := context.Background()
	mustClean(t, ctx)
	q := mustStore(t)
	projectID := newID()
	keyOne, keyTwo := newID(), newID()
	live := time.Now().Add(time.Hour)

	first := &domain.Worker{
		ID: "shared-id", ProjectID: projectID, QueueName: "default", Status: domain.WorkerStatusActive,
		APIKeyID: keyOne, StreamLeaseExpiresAt: &live,
	}
	require.NoError(t, q.RegisterWorker(ctx, first))

	t.Run("WRK-264 another API key cannot take over a live worker id", func(t *testing.T) {
		other := *first
		other.APIKeyID = keyTwo
		require.ErrorIs(t, q.RegisterWorker(ctx, &other), store.ErrWorkerIDInUse)

		var keyID string
		require.NoError(t, testDB.Pool.QueryRow(ctx,
			`SELECT api_key_id::text FROM workers WHERE project_id = $1 AND id = $2`, projectID, first.ID).Scan(&keyID))
		assert.Equal(t, keyOne, keyID)
	})

	t.Run("WRK-264 the same API key reconnects and the liveness flush keeps the owner", func(t *testing.T) {
		same := *first
		same.StreamLeaseExpiresAt = new(time.Now().Add(2 * time.Hour))
		require.NoError(t, q.RegisterWorker(ctx, &same))

		var keyID *string
		require.NoError(t, testDB.Pool.QueryRow(ctx,
			`SELECT api_key_id::text FROM workers WHERE project_id = $1 AND id = $2`, projectID, first.ID).Scan(&keyID))
		if assert.NotNil(t, keyID) {
			assert.Equal(t, keyOne, *keyID)
		}
	})

	t.Run("WRK-264 an expired worker without open tasks can be reused by another key", func(t *testing.T) {
		past := time.Now().Add(-time.Hour)
		_, err := testDB.Pool.Exec(ctx,
			`UPDATE workers SET stream_lease_expires_at = $3 WHERE project_id = $1 AND id = $2`, projectID, first.ID, past)
		require.NoError(t, err)

		other := *first
		other.APIKeyID = keyTwo
		other.StreamLeaseExpiresAt = &live
		require.NoError(t, q.RegisterWorker(ctx, &other))

		var keyID string
		require.NoError(t, testDB.Pool.QueryRow(ctx,
			`SELECT api_key_id::text FROM workers WHERE project_id = $1 AND id = $2`, projectID, first.ID).Scan(&keyID))
		assert.Equal(t, keyTwo, keyID)
	})

	t.Run("WRK-264 the liveness flush fills an identity row from before the column", func(t *testing.T) {
		_, err := testDB.Pool.Exec(ctx,
			`INSERT INTO workers (id, project_id, gateway_id, api_key_id) VALUES ('legacy', $1, 'gw', NULL)`, projectID)
		require.NoError(t, err)
		rows := livenessOf(projectID, "legacy")
		rows[0].APIKeyID = keyTwo
		_, _, err = q.FlushWorkerLiveness(ctx, "gw", rows)
		require.NoError(t, err)

		var keyID *string
		require.NoError(t, testDB.Pool.QueryRow(ctx,
			`SELECT api_key_id::text FROM workers WHERE project_id = $1 AND id = 'legacy'`, projectID).Scan(&keyID))
		if assert.NotNil(t, keyID) {
			assert.Equal(t, keyTwo, *keyID)
		}
	})
}
