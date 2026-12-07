//go:build integration

package webhook_test

import (
	"context"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
	"strait/internal/wake"
	"strait/internal/webhook"

	"github.com/jackc/pgx/v5"
	"github.com/redis/go-redis/v9"
	"github.com/sourcegraph/conc"
	"github.com/stretchr/testify/require"
)

const (
	// loadPollInterval is the interval cmd/strait runs the delivery worker with.
	loadPollInterval = webhook.DefaultPollInterval

	loadFastEndpoints = 99
	loadFastLatency   = 10 * time.Millisecond
	loadBacklogFast   = 1980
	loadBacklogSlow   = 100
	loadArrivals      = 200
	loadArrivalEvery  = 50 * time.Millisecond
	loadWindow        = 30 * time.Second
)

// redisTrips counts what a client sends to Redis: one per command or pipeline.
type redisTrips struct{ n atomic.Int64 }

func (r *redisTrips) DialHook(next redis.DialHook) redis.DialHook {
	return func(ctx context.Context, network, addr string) (net.Conn, error) { return next(ctx, network, addr) }
}

func (r *redisTrips) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		r.n.Add(1)
		return next(ctx, cmd)
	}
}

func (r *redisTrips) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return func(ctx context.Context, cmds []redis.Cmder) error {
		r.n.Add(1)
		return next(ctx, cmds)
	}
}

// arrivals records when each delivery first reached an endpoint.
type arrivals struct {
	mu    sync.Mutex
	first map[string]time.Time
}

func (a *arrivals) record(id string) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if _, ok := a.first[id]; !ok {
		a.first[id] = time.Now()
	}
}

func (a *arrivals) at(id string) (time.Time, bool) {
	a.mu.Lock()
	defer a.mu.Unlock()
	t, ok := a.first[id]
	return t, ok
}

func (a *arrivals) count(ids []string) int {
	a.mu.Lock()
	defer a.mu.Unlock()
	n := 0
	for _, id := range ids {
		if _, ok := a.first[id]; ok {
			n++
		}
	}
	return n
}

type loadEndpoints struct {
	fast []string
	slow string
}

func startLoadEndpoints(b *testing.B, seen *arrivals, slowDown bool) loadEndpoints {
	b.Helper()
	handler := func(latency time.Duration) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			seen.record(r.Header.Get("X-Strait-Delivery-ID"))
			_, _ = io.Copy(io.Discard, r.Body)
			select {
			case <-time.After(latency):
				w.WriteHeader(http.StatusOK)
			case <-r.Context().Done():
			}
		})
	}
	var out loadEndpoints
	for range loadFastEndpoints {
		srv := httptest.NewServer(handler(loadFastLatency))
		b.Cleanup(srv.Close)
		out.fast = append(out.fast, srv.URL)
	}
	slowLatency := loadFastLatency
	if slowDown {
		slowLatency = time.Minute
	}
	slow := httptest.NewServer(handler(slowLatency))
	b.Cleanup(slow.Close)
	b.Cleanup(slow.CloseClientConnections)
	out.slow = slow.URL
	return out
}

func loadDelivery(b *testing.B, ctx context.Context, q *store.Queries, url string) string {
	b.Helper()
	due := time.Now().Add(-time.Second)
	d := &domain.WebhookDelivery{
		WebhookURL:  url,
		RetryPolicy: domain.WebhookRetryPolicyExponential,
		Status:      domain.WebhookStatusPending,
		MaxAttempts: 3,
		NextRetryAt: &due,
		Payload:     []byte(`{"type":"run.completed"}`),
	}
	require.NoError(b, q.CreateWebhookDelivery(ctx, d))
	return d.ID
}

func percentile(sorted []time.Duration, p float64) time.Duration {
	if len(sorted) == 0 {
		return 0
	}
	return sorted[min(int(p*float64(len(sorted))), len(sorted)-1)]
}

// BenchmarkWebhookDelivery sends to 99 fast endpoints and one more. The backlog
// scenarios drain a queue and then keep new deliveries arriving; the trickle
// ones only keep them arriving. With "one_slow" the hundredth endpoint never
// answers. It reports the fast endpoints' drain rate and the time from a
// delivery's creation to its first attempt.
func BenchmarkWebhookDelivery(b *testing.B) {
	for _, scenario := range []struct {
		name     string
		backlog  int
		slowDown bool
	}{
		{"backlog_healthy", loadBacklogFast, false},
		{"backlog_one_slow", loadBacklogFast, true},
		{"trickle_healthy", 0, false},
		{"trickle_one_slow", 0, true},
	} {
		b.Run("EVT-135/"+scenario.name, func(b *testing.B) {
			var rate, p50, p99, worst, dbTrips, kvTrips float64
			for b.Loop() {
				r := runDeliveryLoad(b, scenario.backlog, scenario.slowDown)
				rate += r.rate
				p50 += float64(r.p50.Milliseconds())
				p99 += float64(r.p99.Milliseconds())
				worst += float64(r.worst.Milliseconds())
				dbTrips += r.dbTripsPerDelivery
				kvTrips += r.redisTripsPerDelivery
			}
			n := float64(b.N)
			if scenario.backlog > 0 {
				b.ReportMetric(rate/n, "deliveries/s")
			}
			b.ReportMetric(p50/n, "ttfa-p50-ms")
			b.ReportMetric(p99/n, "ttfa-p99-ms")
			b.ReportMetric(worst/n, "ttfa-max-ms")
			b.ReportMetric(dbTrips/n, "pg-rt/delivery")
			b.ReportMetric(kvTrips/n, "redis-rt/delivery")
		})
	}
}

type loadResult struct {
	rate                  float64
	p50, p99, worst       time.Duration
	dbTripsPerDelivery    float64
	redisTripsPerDelivery float64
}

func runDeliveryLoad(b *testing.B, backlogSize int, slowDown bool) loadResult {
	b.Helper()
	ctx := context.Background()
	require.NoError(b, testDB.CleanTables(ctx))

	db := &testutil.RoundTrips{ScopedOnly: true}
	pool, err := testDB.TracedPool(ctx, db)
	require.NoError(b, err)
	defer pool.Close()
	seed := store.New(testDB.Pool)
	// The arrivals are written as the server writes, so their commits wake.
	arriving := store.New(testutil.WakingPool(b, testDB.ConnStr))
	listener, err := pgx.Connect(ctx, testDB.ConnStr)
	require.NoError(b, err)
	defer func() { _ = listener.Close(context.Background()) }()
	_, err = listener.Exec(ctx, "LISTEN "+wake.WebhookQueue)
	require.NoError(b, err)

	tr, err := testutil.SetupTestRedis(ctx)
	require.NoError(b, err)
	defer tr.Cleanup(ctx)
	rdb := redis.NewClient(tr.Options())
	defer func() { _ = rdb.Close() }()
	kv := &redisTrips{}
	rdb.AddHook(kv)

	seen := &arrivals{first: map[string]time.Time{}}
	endpoints := startLoadEndpoints(b, seen, slowDown)

	// The slow endpoint's rows are the oldest, as they are once it has been down
	// for a while.
	for range loadBacklogSlow {
		loadDelivery(b, ctx, seed, endpoints.slow)
	}
	backlog := make([]string, 0, backlogSize)
	for i := range backlogSize {
		backlog = append(backlog, loadDelivery(b, ctx, seed, endpoints.fast[i%loadFastEndpoints]))
	}

	worker := webhook.NewDeliveryWorker(store.New(pool), slog.New(slog.NewTextHandler(io.Discard, nil)),
		webhook.WithAllowPrivateEndpoints(true),
		webhook.WithCircuitBreaker(webhook.NewRedisWebhookCircuitBreaker(rdb, true)),
		webhook.WithConcurrency(50),
		webhook.WithHTTPTransport(10*time.Second, time.Minute, 100, 50),
	)
	runCtx, cancel := context.WithCancel(db.Scope(ctx))
	var wg conc.WaitGroup
	defer wg.Wait()
	defer cancel()
	started := time.Now()
	wg.Go(func() { _ = worker.RunWorker(runCtx, loadPollInterval) })
	// As cmd/strait wires it: a notification wakes the worker.
	wg.Go(func() {
		for {
			if _, err := listener.WaitForNotification(runCtx); err != nil {
				return
			}
			worker.Wake()
		}
	})

	for time.Since(started) < loadWindow && seen.count(backlog) < len(backlog) {
		time.Sleep(10 * time.Millisecond)
	}
	var result loadResult
	drained := seen.count(backlog)
	if backlogSize > 0 {
		result.rate = float64(drained) / time.Since(started).Seconds()
	}

	created := make(map[string]time.Time, loadArrivals)
	ids := make([]string, 0, loadArrivals)
	ticker := time.NewTicker(loadArrivalEvery)
	defer ticker.Stop()
	for i := range loadArrivals {
		<-ticker.C
		if i%20 == 0 {
			loadDelivery(b, ctx, arriving, endpoints.slow)
		}
		at := time.Now()
		id := loadDelivery(b, ctx, arriving, endpoints.fast[i%loadFastEndpoints])
		created[id] = at
		ids = append(ids, id)
	}
	deadline := time.Now().Add(loadWindow)
	for time.Now().Before(deadline) && seen.count(ids) < len(ids) {
		time.Sleep(10 * time.Millisecond)
	}

	waits := make([]time.Duration, 0, len(ids))
	for _, id := range ids {
		at, ok := seen.at(id)
		if !ok {
			// Never attempted inside the window: count what it has waited.
			at = time.Now()
		}
		waits = append(waits, at.Sub(created[id]))
	}
	slices.Sort(waits)
	result.p50, result.p99, result.worst = percentile(waits, 0.50), percentile(waits, 0.99), waits[len(waits)-1]

	delivered := drained + seen.count(ids)
	if delivered > 0 {
		result.dbTripsPerDelivery = float64(db.Count()) / float64(delivered)
		result.redisTripsPerDelivery = float64(kv.n.Load()) / float64(delivered)
	}
	return result
}
