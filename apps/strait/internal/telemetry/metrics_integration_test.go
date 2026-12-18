//go:build integration

package telemetry_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"testing"
	"time"

	"github.com/google/uuid"
	prom "github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/events"
	"strait/internal/queue"
	"strait/internal/store"
	"strait/internal/telemetry"
	"strait/internal/testutil"
	"strait/internal/testutil/tasks"
	"strait/internal/worker"
)

// standardMetricsChild marks the child process of TestOBS024_OneRunRecordsTheStandardMetrics.
const standardMetricsChild = "STRAIT_TEST_STANDARD_METRICS_CHILD"

// The instruments of a package bind to the first meter provider of the process, which
// another test may have set, so the run has a process of its own, as in production.
func TestOBS024_OneRunRecordsTheStandardMetrics(t *testing.T) {
	if os.Getenv(standardMetricsChild) == "" {
		cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestOBS024_OneRunRecordsTheStandardMetrics$", "-test.v")
		cmd.Env = append(os.Environ(), standardMetricsChild+"=1")
		out, err := cmd.CombinedOutput()
		require.NoError(t, err, string(out))
		return
	}

	metrics, _, shutdown, err := telemetry.InitMetrics("strait", "test")
	require.NoError(t, err)
	defer func() { _ = shutdown(context.Background()) }()

	db := getTestDB(t)
	st := store.New(db.Pool)
	ctx, cancel := context.WithCancel(t.Context())
	group := tasks.New(t)
	defer func() {
		cancel()
		group.Wait()
	}()

	customer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer customer.Close()

	sampler, err := telemetry.NewPoolSampler(db.Pool, 0, nil)
	require.NoError(t, err)
	sampler.Named("shared")
	group.Go(func() { sampler.Run(ctx) })

	relay, err := events.NewRelay(events.Config{
		Store: events.NewStore(st),
		Dial: func(ctx context.Context) (events.Listener, error) {
			listener, err := store.DialOutboxListener(ctx, db.ConnStr)
			if err != nil {
				return nil, err
			}
			return listener, nil
		},
	})
	require.NoError(t, err)
	group.Go(func() { _ = relay.Run(ctx) })

	q := queue.NewPgQueQueue(db.Pool, queue.NewPostgresRunWriter(db.Pool), queue.PgQueConfig{
		TickInterval: 10 * time.Millisecond, ConsumerName: "standard-metrics", ReceiveWindow: 10,
	})
	group.Go(func() { q.RunTicker(ctx) })

	pool := worker.NewPool(1)
	defer func() { _ = pool.Shutdown(context.Background()) }()
	executor := worker.NewExecutor(worker.ExecutorConfig{
		Pool: pool, Queue: q, Wake: make(chan struct{}, 1), Store: st, TxPool: db.Pool,
		HTTPClient: customer.Client(), PollInterval: 100 * time.Millisecond, HeartbeatInterval: time.Second,
		WebhookMaxAttempts: 1, MaxDequeueBatchSize: 1, JWTSigningKey: "standard-metrics-run-token-key-0123456789",
	})
	defer executor.CloseCache()
	executor.Subscribe(worker.MetricsSubscriber(metrics))
	group.Go(func() { executor.Run(ctx) })

	job := &domain.Job{
		ID: uuid.Must(uuid.NewV7()).String(), ProjectID: testutil.ID("project-standard-metrics"),
		Name: "standard metrics", Slug: "standard-metrics", EndpointURL: customer.URL,
		MaxAttempts: 1, TimeoutSecs: 30, Enabled: true, EndpointSigningSecret: "standard-metrics-signing-secret",
	}
	require.NoError(t, st.CreateJob(ctx, job))
	run := &domain.JobRun{ID: uuid.Must(uuid.NewV7()).String(), JobID: job.ID, ProjectID: job.ProjectID}
	require.NoError(t, q.Enqueue(ctx, run))

	require.Eventually(t, func() bool {
		got, err := st.GetRun(ctx, run.ID)
		return err == nil && got.Status == domain.RunStateCompleted
	}, 20*time.Second, 50*time.Millisecond, "the run completes")

	// The relay reads its backlog every 15 seconds.
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		scraped := scrape(c)
		for _, name := range []string{
			"strait_run_transitions_total",
			"strait_run_duration_seconds",
			"strait_run_end_to_end_seconds",
			// The latency of an HTTP call; a run sent to a worker records
			// strait_worker_dispatch_duration_seconds.
			"strait_execution_trace_dispatch_duration_seconds",
			"strait_dispatch_attempts_total",
			"strait_events_outbox_published_total",
		} {
			assert.Positive(c, scraped[name], "OBS-024 one run records %s", name)
		}
		for _, name := range []string{
			"strait_events_outbox_oldest_unpublished_seconds",
			"strait_events_outbox_oldest_unexported_seconds",
			"strait_events_outbox_pending",
			"strait_db_pool_acquired_conns",
			"strait_db_pool_max_conns",
			"strait_db_pool_acquire_waits_total",
			"strait_db_pool_acquire_wait_seconds_total",
		} {
			assert.Contains(c, scraped, name, "OBS-024 the scrape holds it")
		}
	}, 40*time.Second, 250*time.Millisecond)
}

// scrape returns the sum of each family of /metrics, and the count of a histogram.
func scrape(t require.TestingT) map[string]float64 {
	families, err := prom.DefaultGatherer.Gather()
	require.NoError(t, err)
	sums := make(map[string]float64, len(families))
	for _, family := range families {
		sums[family.GetName()] = 0
		for _, m := range family.GetMetric() {
			// The getters of the types a family does not have return zero.
			sums[family.GetName()] += float64(m.GetHistogram().GetSampleCount()) +
				m.GetCounter().GetValue() + m.GetGauge().GetValue()
		}
	}
	return sums
}
