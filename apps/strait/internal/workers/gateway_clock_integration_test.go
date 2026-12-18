//go:build integration

package workers

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
)

// The database judges the lease of a worker stream, so a gateway whose clock is wrong gives its workers a lease of
// the same length as any other, and its workers are neither swept early nor kept long after they are lost.
func TestWorkerLease_DUR095_GatewayClockIsWrong(t *testing.T) {
	ctx := t.Context()
	env := cleanIntegrationEnv(t, ctx)
	const lease = 90 * time.Second
	for name, skew := range map[string]time.Duration{
		"right": 0, "WRK-280 two minutes slow": -2 * time.Minute, "WRK-281 one hour fast": time.Hour,
	} {
		t.Run(name, func(t *testing.T) {
			q, registry := store.New(env.DB.Pool), NewConnectionRegistry()
			w := makeWorker("clock-"+domain.NewIDString(), testutil.ID("proj-clock"), testutil.ID("key-clock"), []string{"q1"}, 4)
			require.NoError(t, registry.Register(w))
			leaseLeft := func() float64 {
				var left float64
				require.NoError(t, env.DB.Pool.QueryRow(ctx,
					`SELECT extract(epoch FROM stream_lease_expires_at - now())::float8 FROM workers WHERE id = $1`, w.WorkerID).Scan(&left))
				return left
			}
			// Registered 60 seconds ago.
			row := workerRow(registry.snapshotOf(w), "gw-clock")
			row.StreamLease = lease - time.Minute
			require.NoError(t, q.RegisterWorker(ctx, row))
			require.InDelta(t, 30, leaseLeft(), 10)

			gatewayNow := time.Now().Add(skew)
			w.live.heartbeatAt.Store(gatewayNow.Add(-20 * time.Second).UnixNano())
			liveness := newWorkerLiveness(registry, q, nil, lease, time.Second)
			liveness.gatewayID = "gw-clock"
			liveness.flush(ctx, gatewayNow)

			assert.InDelta(t, 70, leaseLeft(), 10, "seconds the database gives a worker whose last heartbeat is 20 seconds old")

			_, err := env.DB.Pool.Exec(ctx, `UPDATE workers SET last_seen_at = now() - interval '1 hour' WHERE id = $1`, w.WorkerID)
			require.NoError(t, err)
			evicted, err := q.EvictStaleWorkers(ctx, 30*time.Second)
			require.NoError(t, err)
			assert.Zero(t, evicted, "the sweep of another node leaves the worker alone")
		})
	}
}
