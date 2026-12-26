//go:build integration

package workers

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
	workerv1 "strait/internal/workers/proto/workerv1"
)

// BenchmarkWorkerLiveness replays 30 seconds of liveness work for connected,
// idle workers that heartbeat every 10 seconds, and reports what reaches
// PostgreSQL and Redis per second.
func BenchmarkWorkerLiveness(b *testing.B) {
	for _, workers := range []int{1_000, 10_000} {
		b.Run(fmt.Sprintf("streams=%d", workers), func(b *testing.B) {
			benchmarkWorkerLiveness(b, workers)
		})
	}
}

const (
	livenessBenchWindow    = 30 * time.Second
	livenessBenchHeartbeat = 10 * time.Second
)

type countingConnectionLimit struct{ roundTrips int64 }

func (c *countingConnectionLimit) ReserveConnection(context.Context, domain.WorkerConnectionRef, time.Duration) (domain.WorkerConnection, error) {
	return domain.WorkerConnection{Release: func() {}}, nil
}

func (c *countingConnectionLimit) RenewConnections(_ context.Context, refs []domain.WorkerConnectionRef, _ time.Duration) []error {
	c.roundTrips++
	return make([]error, len(refs))
}

func benchmarkWorkerLiveness(b *testing.B, count int) {
	b.Helper()
	ctx := context.Background()
	require.NoError(b, grpcTestEnv.Clean(ctx))

	counter := &testutil.RoundTrips{}
	pool, err := grpcTestEnv.DB.TracedPool(ctx, counter)
	require.NoError(b, err)
	b.Cleanup(pool.Close)

	start := time.Now()
	registry := NewConnectionRegistry()
	connected := make([]*ConnectedWorker, 0, count)
	for i := range count {
		w := makeWorker(
			fmt.Sprintf("bench-worker-%d", i),
			testutil.ID(fmt.Sprintf("bench-project-%d", i/1000)),
			testutil.ID(fmt.Sprintf("bench-key-%d", i/100)),
			[]string{"default"}, 4,
		)
		w.live = newStreamLiveness("reservation", w.Status, start)
		require.NoError(b, registry.Register(w))
		require.NoError(b, store.New(grpcTestEnv.DB.Pool).RegisterWorker(ctx, workerRow(*w, "")))
		connected = append(connected, w)
	}

	limit := &countingConnectionLimit{}
	svc := &workerService{
		queries:         store.New(pool),
		pub:             &noopPublisher{},
		registry:        registry,
		resultChannels:  NewResultChannelRegistry(),
		connectionLimit: limit,
	}
	liveness := newWorkerLiveness(registry, svc.queries, limit, svc.workerConnectionLease(), 15*time.Second)
	counter.Reset()

	// Heartbeats are spread over the flushes of one heartbeat interval.
	flushesPerHeartbeat := int(livenessBenchHeartbeat / livenessFlushInterval)
	now := start
	for b.Loop() {
		for tick := range int(livenessBenchWindow / livenessFlushInterval) {
			for i := tick % flushesPerHeartbeat; i < len(connected); i += flushesPerHeartbeat {
				svc.handleHeartbeat(connected[i].WorkerID, connected[i].ProjectID, &workerv1.Heartbeat{})
			}
			now = now.Add(livenessFlushInterval)
			liveness.flush(ctx, now)
		}
	}

	seconds := float64(b.N) * livenessBenchWindow.Seconds()
	b.ReportMetric(float64(counter.Count())/seconds, "pg-stmt/s")
	b.ReportMetric(float64(limit.roundTrips)/seconds, "redis-rt/s")
}
