//go:build integration

package grpc

import (
	"context"
	"fmt"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// countingAppender counts the transactions the group commit opens.
type countingAppender struct {
	inner *store.Queries
	calls atomic.Int64
}

func (c *countingAppender) AppendAuditEvents(ctx context.Context, events ...*domain.AuditEvent) error {
	c.calls.Add(1)
	return c.inner.AppendAuditEvents(ctx, events...)
}

// A reconnect storm of two projects goes through the group commit: the chains still verify, hold
// every event once, keep each worker's connect before its disconnect, and cost far fewer appends
// than events.
func TestAuditGroup_StormKeepsTheChainsValidAndOrdered(t *testing.T) {
	ctx := context.Background()
	env := cleanIntegrationEnv(t, ctx)

	queries := store.New(env.DB.Pool)
	key, err := store.DeriveAuditSigningKey("audit-group-integration")
	require.NoError(t, err)
	queries.SetAuditSigningKey(key)

	counter := &countingAppender{inner: queries}
	g := newAuditGroup(counter)
	runCtx, stop := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() { defer close(done); g.run(runCtx) }()
	t.Cleanup(func() { stop(); <-done })

	projects := []string{testutil.ID("audit-group-a"), testutil.ID("audit-group-b")}
	const workersPerProject = 150
	var wg sync.WaitGroup
	for _, project := range projects {
		for w := range workersPerProject {
			workerID := fmt.Sprintf("worker-%03d", w)
			wg.Go(func() {
				for _, action := range []string{domain.AuditActionWorkerConnected, domain.AuditActionWorkerDisconnected} {
					ev := &domain.AuditEvent{
						ProjectID: project, ActorID: "worker:" + workerID, ActorType: "worker",
						Action: action, ResourceType: "worker", ResourceID: workerID, CreatedAt: time.Now(),
					}
					assert.NoError(t, g.submit(ctx, ev))
				}
			})
		}
	}
	wg.Wait()

	total := len(projects) * workersPerProject * 2
	assert.Less(t, int(counter.calls.Load()), total/3, "%d events took %d appends", total, counter.calls.Load())

	for _, project := range projects {
		verified, err := queries.VerifyAuditChain(ctx, project)
		require.NoError(t, err)
		assert.True(t, verified.Valid, "chain of %s verifies", project)
		assert.Equal(t, workersPerProject*2, verified.EventsChecked, "chain of %s holds every event once", project)

		scope, err := store.NewProjectScope(project)
		require.NoError(t, err)
		events, err := queries.ListAuditEventsScoped(ctx, scope, "", "worker", "", 1000, nil, nil, nil, true)
		require.NoError(t, err)
		require.Len(t, events, workersPerProject*2)
		connectedAt := make(map[string]int64)
		for i, ev := range events {
			assert.EqualValues(t, i+1, ev.Seq, "positions of %s are dense", project)
			switch ev.Action {
			case domain.AuditActionWorkerConnected:
				connectedAt[ev.ResourceID] = ev.Seq
			case domain.AuditActionWorkerDisconnected:
				first, ok := connectedAt[ev.ResourceID]
				if assert.True(t, ok, "%s disconnected before it connected", ev.ResourceID) {
					assert.Less(t, first, ev.Seq, "%s connects before it disconnects", ev.ResourceID)
				}
			}
		}
	}
}

// BenchmarkAuditLifecycleStorm is every stream of one project connecting at once, the events they
// append to one chain, and what each caller waits: with the group commit stopped, so each event
// opens its own transaction, and with it running. One op is the whole storm.
func BenchmarkAuditLifecycleStorm(b *testing.B) {
	for _, streams := range []int{1_000, 10_000} {
		for _, mode := range []string{"direct", "group"} {
			b.Run(fmt.Sprintf("streams=%d/%s", streams, mode), func(b *testing.B) {
				ctx := context.Background()
				require.NoError(b, grpcTestEnv.Clean(ctx))
				queries := store.New(grpcTestEnv.DB.Pool)
				key, err := store.DeriveAuditSigningKey("audit-group-storm")
				require.NoError(b, err)
				queries.SetAuditSigningKey(key)
				counter := &countingAppender{inner: queries}
				g := newAuditGroup(counter)
				if mode == "group" {
					runCtx, stop := context.WithCancel(ctx)
					done := make(chan struct{})
					go func() { defer close(done); g.run(runCtx) }()
					b.Cleanup(func() { stop(); <-done })
					require.Eventually(b, func() bool {
						g.mu.Lock()
						defer g.mu.Unlock()
						return g.running
					}, 5*time.Second, time.Millisecond)
				}
				project := testutil.ID("audit-storm-project")

				b.ResetTimer()
				var latencyMu sync.Mutex
				latencies := make([]time.Duration, 0, streams)
				start := time.Now()
				var wg sync.WaitGroup
				for i := range streams {
					wg.Go(func() {
						ev := &domain.AuditEvent{
							ProjectID: project, ActorID: "worker", ActorType: "worker", Action: domain.AuditActionWorkerConnected,
							ResourceType: "worker", ResourceID: fmt.Sprintf("worker-%05d", i), CreatedAt: time.Now(),
						}
						began := time.Now()
						if err := g.submit(ctx, ev); err != nil {
							b.Error(err)
							return
						}
						latencyMu.Lock()
						latencies = append(latencies, time.Since(began))
						latencyMu.Unlock()
					})
				}
				wg.Wait()
				elapsed := time.Since(start)
				b.StopTimer()

				sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
				b.ReportMetric(float64(counter.calls.Load()), "appends")
				b.ReportMetric(float64(counter.calls.Load())/elapsed.Seconds(), "appends/s")
				b.ReportMetric(float64(streams)/elapsed.Seconds(), "events/s")
				b.ReportMetric(float64(latencies[len(latencies)/2].Microseconds())/1000, "p50-ms")
				b.ReportMetric(float64(latencies[len(latencies)*99/100].Microseconds())/1000, "p99-ms")
			})
		}
	}
}
