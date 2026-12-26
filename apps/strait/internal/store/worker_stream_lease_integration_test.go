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

	const first = time.Minute
	worker := &domain.Worker{
		ID: "leased", ProjectID: projectID, EnvironmentID: staging.EnvironmentID(), QueueName: "default",
		Status: domain.WorkerStatusActive, StreamLease: first,
	}
	// lease is what the database says is left.
	lease := func(t *testing.T) time.Duration {
		t.Helper()
		var seconds float64
		require.NoError(t, testDB.Pool.QueryRow(ctx,
			`SELECT extract(epoch FROM stream_lease_expires_at - now())::float8 FROM workers WHERE id = $1 AND project_id = $2`, worker.ID, projectID).Scan(&seconds))
		return time.Duration(seconds * float64(time.Second))
	}

	t.Run("WRK-236 the first registration stores the lease", func(t *testing.T) {
		require.NoError(t, q.RegisterWorker(ctx, worker))
		assert.InDelta(t, first, lease(t), float64(10*time.Second))
	})
	t.Run("WRK-236 a registration without a lease keeps the stored one", func(t *testing.T) {
		row := *worker
		row.StreamLease = 0
		require.NoError(t, q.RegisterWorker(ctx, &row))
		assert.InDelta(t, first, lease(t), float64(10*time.Second))
	})
	t.Run("WRK-236 a reconnect stores its own lease", func(t *testing.T) {
		row := *worker
		row.StreamLease = first + time.Minute
		require.NoError(t, q.RegisterWorker(ctx, &row))
		assert.InDelta(t, first+time.Minute, lease(t), float64(10*time.Second))
	})
	t.Run("WRK-236 a refused registration leaves the lease of the live worker", func(t *testing.T) {
		row := *worker
		row.EnvironmentID, row.StreamLease = production.EnvironmentID(), time.Hour
		require.ErrorIs(t, q.RegisterWorker(ctx, &row), store.ErrWorkerIDInUse)
		assert.InDelta(t, first+time.Minute, lease(t), float64(10*time.Second))
	})
}
