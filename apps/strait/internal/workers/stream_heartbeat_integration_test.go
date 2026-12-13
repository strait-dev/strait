//go:build integration

package workers

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
	workerv1 "strait/internal/workers/proto/workerv1"
)

// TestIntegration_WorkerLiveness pins what reaches the workers table from a
// connected stream, and when another node may call that stream lost.
func TestIntegration_WorkerLiveness(t *testing.T) {
	ctx := context.Background()
	const lease = 90 * time.Second

	type row struct {
		status string
		seenAt time.Time
		lease  *time.Time
	}

	setup := func(t *testing.T, workerID string) (*testutil.TestEnv, *store.Queries, *ConnectionRegistry, *ConnectedWorker, func() row) {
		t.Helper()
		env := cleanIntegrationEnv(t, ctx)
		q := store.New(env.DB.Pool)
		projectID := testutil.ID("proj-liveness")
		_, err := env.DB.Pool.Exec(ctx, `
			INSERT INTO workers (id, project_id, queue_name, hostname, version, status, last_seen_at, registered_at)
			VALUES ($1, $2, 'q', 'host1', '1.0', 'active', now() - interval '1 hour', now() - interval '1 hour')`,
			workerID, projectID)
		require.NoError(t, err)
		registry := NewConnectionRegistry()
		w := makeWorker(workerID, projectID, testutil.ID("key-liveness"), []string{"q"}, 4)
		require.NoError(t, registry.Register(w))
		read := func() row {
			var r row
			require.NoError(t, env.DB.Pool.QueryRow(ctx,
				`SELECT status, last_seen_at, stream_lease_expires_at FROM workers WHERE id = $1 AND project_id = $2`,
				workerID, projectID).Scan(&r.status, &r.seenAt, &r.lease))
			return r
		}
		return env, q, registry, w, read
	}

	t.Run("WRK-066 a heartbeat writes nothing until the flush renews the lease", func(t *testing.T) {
		_, q, registry, w, read := setup(t, "hb-worker")
		before := read()
		svc := &workerService{queries: q, pub: &noopPublisher{}, registry: registry, resultChannels: NewResultChannelRegistry()}
		liveness := newWorkerLiveness(registry, q, nil, lease, time.Hour)

		svc.handleHeartbeat(w.WorkerID, w.ProjectID, &workerv1.Heartbeat{})
		require.Equal(t, before, read())
		liveness.flush(ctx, time.Now())

		after := read()
		require.NotNil(t, after.lease)
		assert.True(t, after.lease.After(time.Now()))
		assert.True(t, after.seenAt.Equal(before.seenAt), "last_seen_at has its own interval")
	})

	t.Run("WRK-077 a flush past the sync interval marks the worker seen", func(t *testing.T) {
		_, q, registry, _, read := setup(t, "seen-worker")
		before := read()

		newWorkerLiveness(registry, q, nil, lease, 15*time.Second).flush(ctx, time.Now().Add(16*time.Second))

		assert.True(t, read().seenAt.After(before.seenAt))
	})

	// A node that dies stops flushing. Another node's sweep calls its workers
	// lost when the stored lease runs out, so the lease must end where the last
	// heartbeat put it however late the flush that wrote it ran.
	t.Run("WRK-067 a lost node's worker is swept one lease after its last heartbeat", func(t *testing.T) {
		for _, tc := range []struct {
			name         string
			heartbeatAge time.Duration
			wantSwept    bool
		}{
			{name: "WRK-067 inside the lease", heartbeatAge: lease - 5*time.Second, wantSwept: false},
			{name: "WRK-067 past the lease", heartbeatAge: lease + 5*time.Second, wantSwept: true},
		} {
			t.Run(tc.name, func(t *testing.T) {
				env, q, registry, w, read := setup(t, "lost-worker")
				heartbeat := time.Now().Add(-tc.heartbeatAge).Truncate(time.Microsecond)
				registry.recordHeartbeat(w.ProjectID, w.WorkerID, heartbeat)
				newWorkerLiveness(registry, q, nil, lease, time.Hour).flush(ctx, time.Now())
				stored := read().lease
				require.NotNil(t, stored)
				require.True(t, stored.Equal(heartbeat.Add(lease)), "lease %s, want %s", stored, heartbeat.Add(lease))
				_, err := env.DB.Pool.Exec(ctx, `UPDATE workers SET last_seen_at = $1 WHERE id = $2`, heartbeat, w.WorkerID)
				require.NoError(t, err)

				// The sweep of a node that does not hold the stream.
				evicted, err := q.EvictStaleWorkersExceptRefs(ctx, time.Now().Add(-30*time.Second), nil)

				require.NoError(t, err)
				want, status := int64(0), domain.WorkerStatusActive
				if tc.wantSwept {
					want, status = 1, domain.WorkerStatusOffline
				}
				assert.Equal(t, want, evicted)
				assert.Equal(t, string(status), read().status)
			})
		}
	})

	t.Run("WRK-155 a flush writes only the row of the stream's own project", func(t *testing.T) {
		env, q, registry, w, _ := setup(t, "shared-id")
		other := testutil.ID("proj-liveness-other")
		_, err := env.DB.Pool.Exec(ctx, `
			INSERT INTO workers (id, project_id, queue_name, hostname, version, status)
			VALUES ($1, $2, 'q', 'host2', '1.0', 'offline')`, w.WorkerID, other)
		require.NoError(t, err)
		registry.recordHeartbeat(w.ProjectID, w.WorkerID, time.Now())

		newWorkerLiveness(registry, q, nil, lease, time.Hour).flush(ctx, time.Now())

		var status string
		var otherLease *time.Time
		require.NoError(t, env.DB.Pool.QueryRow(ctx,
			`SELECT status, stream_lease_expires_at FROM workers WHERE id = $1 AND project_id = $2`,
			w.WorkerID, other).Scan(&status, &otherLease))
		assert.Equal(t, "offline", status)
		assert.Nil(t, otherLease)
	})
}
