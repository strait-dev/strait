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

// The registration of a stream writes the worker's row and its lease in one statement, so a storm of
// connects waits for the database pool once per stream and not twice.
func TestRegisterWorker_StreamLease(t *testing.T) {
	ctx := context.Background()
	mustClean(t, ctx)
	q := mustStore(t)
	projectID := newID()
	project := scopedProject(projectID)
	staging := mustEnvironmentScope(t, ctx, q, project, "staging")
	production := mustEnvironmentScope(t, ctx, q, project, "production")

	first := time.Now().Add(time.Minute).Truncate(time.Millisecond)
	worker := &domain.Worker{
		ID: "leased", ProjectID: projectID, EnvironmentID: staging.EnvironmentID(), QueueName: "default",
		Status: domain.WorkerStatusActive, StreamLeaseExpiresAt: &first,
	}
	lease := func(t *testing.T) time.Time {
		t.Helper()
		var until time.Time
		require.NoError(t, testDB.Pool.QueryRow(ctx,
			`SELECT stream_lease_expires_at FROM workers WHERE id = $1 AND project_id = $2`, worker.ID, projectID).Scan(&until))
		return until
	}

	t.Run("WRK-236 the first registration stores the lease", func(t *testing.T) {
		require.NoError(t, q.RegisterWorker(ctx, worker))
		assert.WithinDuration(t, first, lease(t), 0)
	})
	t.Run("WRK-236 a registration without a lease keeps the stored one", func(t *testing.T) {
		row := *worker
		row.StreamLeaseExpiresAt = nil
		require.NoError(t, q.RegisterWorker(ctx, &row))
		assert.WithinDuration(t, first, lease(t), 0)
	})
	t.Run("WRK-236 a reconnect stores its own lease", func(t *testing.T) {
		row := *worker
		row.StreamLeaseExpiresAt = new(first.Add(time.Minute))
		require.NoError(t, q.RegisterWorker(ctx, &row))
		assert.WithinDuration(t, first.Add(time.Minute), lease(t), 0)
	})
	t.Run("WRK-236 a refused registration leaves the lease of the live worker", func(t *testing.T) {
		row := *worker
		row.EnvironmentID, row.StreamLeaseExpiresAt = production.EnvironmentID(), new(first.Add(time.Hour))
		require.ErrorIs(t, q.RegisterWorker(ctx, &row), store.ErrWorkerIDInUse)
		assert.WithinDuration(t, first.Add(time.Minute), lease(t), 0)
	})
}
