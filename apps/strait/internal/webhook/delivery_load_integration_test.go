//go:build integration

package webhook_test

import (
	"context"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/publicid"
	"strait/internal/store"
	"strait/internal/testutil"
	"strait/internal/testutil/tasks"
	"strait/internal/wake"
	"strait/internal/webhook"
)

const (
	// loadPollInterval is the interval cmd/strait runs the delivery worker with.
	loadPollInterval = webhook.DefaultPollInterval

	loadFastEndpoints = 99
	loadFastLatency   = 10 * time.Millisecond
	loadBacklogFast   = 1980
	loadBacklogSlow   = 100
	loadWindow        = 30 * time.Second
)

// arrivalShape is how new deliveries arrive while the worker runs: count of them
// in all, from producers that each create one every `every`, and with slowEvery
// above zero, one extra delivery for the slow endpoint after that many.
type arrivalShape struct {
	count, producers int
	every            time.Duration
	slowEvery        int
}

var (
	// steadyArrivals is 20 a second from one producer.
	steadyArrivals = arrivalShape{count: 200, producers: 1, every: 50 * time.Millisecond, slowEvery: 20}
	// highArrivals is 1,000 a second for 5 seconds, from 8 producers, as the
	// events of a busy project would come.
	highArrivals = arrivalShape{count: 5000, producers: 8, every: 8 * time.Millisecond}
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

func startLoadEndpoints(tb testing.TB, seen *arrivals, slowDown bool) loadEndpoints {
	tb.Helper()
	handler := func(latency time.Duration) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			seen.record(publicid.UUID(r.Header.Get("X-Strait-Delivery-Id")))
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
		tb.Cleanup(srv.Close)
		out.fast = append(out.fast, srv.URL)
	}
	slowLatency := loadFastLatency
	if slowDown {
		slowLatency = time.Minute
	}
	slow := httptest.NewServer(handler(slowLatency))
	tb.Cleanup(slow.Close)
	tb.Cleanup(slow.CloseClientConnections)
	out.slow = slow.URL
	return out
}

func loadDelivery(tb testing.TB, ctx context.Context, q *store.Queries, url string) string {
	tb.Helper()
	due := time.Now().Add(-time.Second)
	d := &domain.WebhookDelivery{
		WebhookURL:  url,
		RetryPolicy: domain.WebhookRetryPolicyExponential,
		Status:      domain.WebhookStatusPending,
		MaxAttempts: 3,
		NextRetryAt: &due,
		Payload:     []byte(`{"type":"run.completed"}`),
	}
	require.NoError(tb, q.CreateWebhookDelivery(ctx, d))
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
				r := runDeliveryLoad(b, scenario.backlog, scenario.slowDown, steadyArrivals)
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

// BenchmarkWebhookDeliveryRate sends 1,000 deliveries a second to 100 healthy
// endpoints and reports the time from a delivery's creation to its first attempt.
func BenchmarkWebhookDeliveryRate(b *testing.B) {
	b.Run("EVT-135/rate_1000_per_s", func(b *testing.B) {
		var p50, p99, worst, dbTrips, kvTrips float64
		for b.Loop() {
			r := runDeliveryLoad(b, 0, false, highArrivals)
			p50 += float64(r.p50.Milliseconds())
			p99 += float64(r.p99.Milliseconds())
			worst += float64(r.worst.Milliseconds())
			dbTrips += r.dbTripsPerDelivery
			kvTrips += r.redisTripsPerDelivery
		}
		n := float64(b.N)
		b.ReportMetric(p50/n, "ttfa-p50-ms")
		b.ReportMetric(p99/n, "ttfa-p99-ms")
		b.ReportMetric(worst/n, "ttfa-max-ms")
		b.ReportMetric(dbTrips/n, "pg-rt/delivery")
		b.ReportMetric(kvTrips/n, "redis-rt/delivery")
	})
}

type loadResult struct {
	rate            float64
	p50, p99, worst time.Duration
	// arrived is how many deliveries arrived while the worker ran, and missed how many of them were not
	// attempted inside the window.
	arrived, missed       int
	dbTripsPerDelivery    float64
	redisTripsPerDelivery float64
}

func runDeliveryLoad(tb testing.TB, backlogSize int, slowDown bool, shape arrivalShape) loadResult {
	tb.Helper()
	ctx := context.Background()
	require.NoError(tb, testDB.CleanTables(ctx))

	db := &testutil.RoundTrips{ScopedOnly: true}
	pool, err := testDB.TracedPool(ctx, db)
	require.NoError(tb, err)
	defer pool.Close()
	seed := store.New(testDB.Pool)
	// The arrivals are written as the server writes, so their commits wake.
	arriving := store.New(testutil.WakingPool(tb, testDB.ConnStr))
	listener, err := pgx.Connect(ctx, testDB.ConnStr)
	require.NoError(tb, err)
	defer func() { _ = listener.Close(context.Background()) }()
	_, err = listener.Exec(ctx, "LISTEN "+wake.WebhookQueue)
	require.NoError(tb, err)

	tr, err := testutil.SetupTestRedis(ctx)
	require.NoError(tb, err)
	defer tr.Cleanup(ctx)
	rdb := redis.NewClient(tr.Options())
	defer func() { _ = rdb.Close() }()
	kv := &redisTrips{}
	rdb.AddHook(kv)

	seen := &arrivals{first: map[string]time.Time{}}
	endpoints := startLoadEndpoints(tb, seen, slowDown)

	// The slow endpoint's rows are the oldest, as they are once it has been down
	// for a while.
	for range loadBacklogSlow {
		loadDelivery(tb, ctx, seed, endpoints.slow)
	}
	backlog := make([]string, 0, backlogSize)
	for i := range backlogSize {
		backlog = append(backlog, loadDelivery(tb, ctx, seed, endpoints.fast[i%loadFastEndpoints]))
	}

	worker := webhook.NewDeliveryWorker(store.New(pool), slog.New(slog.DiscardHandler),
		webhook.WithAllowPrivateEndpoints(true),
		webhook.WithCircuitBreaker(webhook.NewRedisWebhookCircuitBreaker(rdb, true)),
		webhook.WithConcurrency(50),
		webhook.WithHTTPTransport(10*time.Second, time.Minute, 100, 50),
	)
	runCtx, cancel := context.WithCancel(db.Scope(ctx))
	wg := tasks.New(tb)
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

	created := make(map[string]time.Time, shape.count)
	ids := make([]string, 0, shape.count)
	var feeding sync.Mutex
	producers := tasks.New(tb)
	for p := range shape.producers {
		producers.Go(func() {
			ticker := time.NewTicker(shape.every)
			defer ticker.Stop()
			for i := p; i < shape.count; i += shape.producers {
				<-ticker.C
				if shape.slowEvery > 0 && i%shape.slowEvery == 0 {
					loadDelivery(tb, ctx, arriving, endpoints.slow)
				}
				at := time.Now()
				id := loadDelivery(tb, ctx, arriving, endpoints.fast[i%loadFastEndpoints])
				feeding.Lock()
				created[id] = at
				ids = append(ids, id)
				feeding.Unlock()
			}
		})
	}
	producers.Wait()
	deadline := time.Now().Add(loadWindow)
	for time.Now().Before(deadline) && seen.count(ids) < len(ids) {
		time.Sleep(10 * time.Millisecond)
	}

	waits := make([]time.Duration, 0, len(ids))
	result.arrived = len(ids)
	for _, id := range ids {
		at, ok := seen.at(id)
		if !ok {
			// Never attempted inside the window: count what it has waited.
			at = time.Now()
			result.missed++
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

// TestWebhookDeliveryFirstAttemptP99 is EVT-135: with healthy endpoints and a normal load, every delivery
// is attempted, and the p99 from its commit to its first attempt is under the operations target of 10 s.
// LOADTEST_WEBHOOK_SHAPE=high sends 1,000 a second for 5 s in place of the steady 20 a second.
func TestWebhookDeliveryFirstAttemptP99(t *testing.T) { //nolint:paralleltest // runDeliveryLoad truncates the database the package shares
	shape, name := steadyArrivals, "steady"
	if os.Getenv("LOADTEST_WEBHOOK_SHAPE") == "high" {
		shape, name = highArrivals, "high"
	}
	bound := 10 * time.Second
	if v, err := time.ParseDuration(os.Getenv("LOADTEST_WEBHOOK_P99")); err == nil {
		bound = v
	}

	r := runDeliveryLoad(t, 0, false, shape)
	t.Logf("EVT-135 %s: %d deliveries, missed=%d, first attempt p50=%s p99=%s max=%s (bound %s), %.1f pg and %.1f redis round trips each",
		name, r.arrived, r.missed, r.p50, r.p99, r.worst, bound, r.dbTripsPerDelivery, r.redisTripsPerDelivery)
	assert.Equal(t, shape.count, r.arrived)
	assert.Zero(t, r.missed, "EVT-135: a delivery to a healthy endpoint was not attempted within %s", loadWindow)
	assert.Less(t, r.p99, bound, "EVT-135: the p99 from commit to first attempt is over the bound")
}
