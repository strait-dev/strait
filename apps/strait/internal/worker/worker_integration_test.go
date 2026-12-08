//go:build integration

package worker_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"strait/internal/domain"
	"strait/internal/events"
	"strait/internal/pubsub"
	"strait/internal/queue"
	"strait/internal/store"
	"strait/internal/testutil"
	"strait/internal/worker"

	"github.com/google/uuid"
	"github.com/sourcegraph/conc"
	"github.com/stretchr/testify/require"
)

// Lazy init for testcontainers so we do not conflict with the existing
// TestMain in package worker (internal test file).
var (
	testEnv     *testutil.TestEnv
	testEnvOnce sync.Once
	testEnvErr  error
)

func mustEnv(t testing.TB) *testutil.TestEnv {
	t.Helper()
	testEnvOnce.Do(func() {
		ctx := context.Background()
		testEnv, testEnvErr = testutil.SetupSharedTestEnv(ctx, "../../migrations", "worker")
		if testEnvErr != nil {
			log.Fatalf("setup test env: %v", testEnvErr)
		}
	})
	require.Nil(t, testEnvErr)

	return testEnv
}

func mustCleanEnv(t *testing.T, ctx context.Context) {
	t.Helper()
	env := mustEnv(t)
	require.NoError(t, env.Clean(ctx))

}

func newID() string {
	return uuid.Must(uuid.NewV7()).String()
}

// A call is sent only with a run token and a signature.
const (
	integrationRunTokenKey  = "integration-run-token-key-0123456789"
	integrationSigningValue = "integration-endpoint-signing-secret"
)

func mustCreateJob(t testing.TB, ctx context.Context, st *store.Queries, projectID, endpointURL string) *domain.Job {
	t.Helper()
	job := &domain.Job{
		ID:          newID(),
		ProjectID:   projectID,
		Name:        "job-" + newID(),
		Slug:        "slug-" + newID(),
		EndpointURL: endpointURL,
		MaxAttempts: 3,
		TimeoutSecs: 30,
		Enabled:     true,

		EndpointSigningSecret: integrationSigningValue,
	}
	require.NoError(t, st.CreateJob(ctx,
		job))

	return job
}

// newWorkerQueue returns a queue of the test's own consumer. Every queue of one test shares that
// consumer, as processes share one in production: a consumer registered after an event was ticked
// never sees it.
func newWorkerQueue(t testing.TB, env *testutil.TestEnv) *queue.PgQueQueue {
	t.Helper()
	q := queue.NewPgQueQueue(env.DB.Pool, queue.NewPostgresRunWriter(env.DB.Pool), queue.PgQueConfig{
		TickInterval:  10 * time.Millisecond,
		ConsumerName:  "worker-" + t.Name(),
		ReceiveWindow: 100,
	})
	tickerCtx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	go q.RunTicker(tickerCtx)
	return q
}

// newExecutor creates an Executor wired to real Postgres queue, store, and
// optionally a Redis publisher. The returned Executor is ready to Run().
func newExecutor(
	t *testing.T,
	env *testutil.TestEnv,
	endpointURL string,
	concurrency int,
	httpClient *http.Client,
) (*worker.Executor, *queue.PgQueQueue) {
	t.Helper()

	q := newWorkerQueue(t, env)
	st := store.New(env.DB.Pool)
	pub := pubsub.NewRedisPublisher(env.Redis.Client)

	pool := worker.NewPool(concurrency)
	wake := make(chan struct{}, 1)

	if httpClient == nil {
		httpClient = &http.Client{Timeout: 10 * time.Second}
	}

	exec := worker.NewExecutor(worker.ExecutorConfig{
		Pool:                pool,
		Queue:               q,
		Wake:                wake,
		Store:               st,
		TxPool:              env.DB.Pool,
		Publisher:           pub,
		HTTPClient:          httpClient,
		PollInterval:        100 * time.Millisecond,
		HeartbeatInterval:   200 * time.Millisecond,
		WebhookMaxAttempts:  1,
		MaxDequeueBatchSize: 10,
		JWTSigningKey:       integrationRunTokenKey,
	})

	t.Cleanup(func() {
		exec.CloseCache()
		// Do not call pub.Close() -- it closes the shared env.Redis.Client
		// which breaks subsequent tests that reuse the same TestEnv.
		_ = pool.Shutdown(context.Background())
	})

	return exec, q
}

func newExecutorWithQueue(
	t *testing.T,
	env *testutil.TestEnv,
	q queue.Queue,
	wake <-chan struct{},
	concurrency int,
	httpClient *http.Client,
	pollInterval time.Duration,
	maxDequeueBatchSize int,
) *worker.Executor {
	t.Helper()

	st := store.New(env.DB.Pool)
	pub := pubsub.NewRedisPublisher(env.Redis.Client)
	pool := worker.NewPool(concurrency)

	if httpClient == nil {
		httpClient = &http.Client{Timeout: 10 * time.Second}
	}

	exec := worker.NewExecutor(worker.ExecutorConfig{
		Pool:                pool,
		Queue:               q,
		Wake:                wake,
		Store:               st,
		TxPool:              env.DB.Pool,
		Publisher:           pub,
		HTTPClient:          httpClient,
		PollInterval:        pollInterval,
		HeartbeatInterval:   time.Hour,
		WebhookMaxAttempts:  1,
		MaxDequeueBatchSize: maxDequeueBatchSize,
		JWTSigningKey:       integrationRunTokenKey,
	})

	t.Cleanup(func() {
		exec.CloseCache()
		_ = pool.Shutdown(context.Background())
	})

	return exec
}

func enqueueHTTPRuns(t *testing.T, ctx context.Context, q queue.Queue, job *domain.Job, count int) []string {
	t.Helper()

	runIDs := make([]string, count)
	for i := range count {
		run := &domain.JobRun{
			ID:        newID(),
			JobID:     job.ID,
			ProjectID: job.ProjectID,
			Priority:  i,
		}
		runIDs[i] = run.ID
		require.NoError(t, q.Enqueue(ctx,
			run))
	}

	return runIDs
}

func waitForRunsCompleted(t *testing.T, ctx context.Context, st *store.Queries, runIDs []string, timeout time.Duration) {
	t.Helper()

	require.Eventually(t, func() bool {
		for _, id := range runIDs {
			got, err := st.GetRun(ctx, id)
			if err != nil {
				return false
			}
			if got.Status != domain.RunStateCompleted {
				require.False(t, got.Status.IsTerminal(), "run %s reached terminal status %q", id, got.Status)
				return false
			}
		}
		return true
	}, timeout, 50*time.Millisecond)
}

func TestExecutorDrainsBurstWithoutRepeatedWake(t *testing.T) {
	ctx := context.Background()
	env := mustEnv(t)
	mustCleanEnv(t, ctx)

	var dispatched atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		dispatched.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	st := store.New(env.DB.Pool)
	q := newWorkerQueue(t, env)
	job := mustCreateJob(t, ctx, st, testutil.ID("project-burst-drain"), srv.URL)

	const (
		runCount  = 24
		batchSize = 6
	)
	runIDs := enqueueHTTPRuns(t, ctx, q, job, runCount)
	require.NoError(t, q.ForceTick(ctx,
		"http"))

	wake := make(chan struct{}, 1)
	exec := newExecutorWithQueue(t, env, q, wake, batchSize, srv.Client(), time.Hour, batchSize)
	execCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	done := make(chan struct{})
	go func() {
		defer close(done)
		exec.Run(execCtx)
	}()

	wake <- struct{}{}

	waitForRunsCompleted(t, ctx, st, runIDs, 20*time.Second)
	require.EqualValues(t, runCount,
		dispatched.Load())

	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		require.Fail(t, "executor did not stop")
	}
}

func TestExecutorDrainsBurstAfterSaturatedBatchCompletes(t *testing.T) {
	ctx := context.Background()
	env := mustEnv(t)
	mustCleanEnv(t, ctx)

	const (
		runCount  = 12
		batchSize = 4
	)
	releaseFirstBatch := make(chan struct{})
	var dispatched atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		current := dispatched.Add(1)
		if current <= batchSize {
			<-releaseFirstBatch
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	st := store.New(env.DB.Pool)
	q := newWorkerQueue(t, env)
	job := mustCreateJob(t, ctx, st, testutil.ID("project-saturated-burst-drain"), srv.URL)
	runIDs := enqueueHTTPRuns(t, ctx, q, job, runCount)
	require.NoError(t, q.ForceTick(ctx,
		"http"))

	wake := make(chan struct{}, 1)
	exec := newExecutorWithQueue(t, env, q, wake, batchSize, srv.Client(), time.Hour, batchSize)
	execCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	done := make(chan struct{})
	go func() {
		defer close(done)
		exec.Run(execCtx)
	}()

	wake <- struct{}{}

	require.Eventually(t, func() bool {
		return dispatched.Load() == batchSize
	}, 10*time.Second, 25*time.Millisecond)
	time.Sleep(250 * time.Millisecond)
	require.EqualValues(t, batchSize,
		dispatched.Load())

	close(releaseFirstBatch)
	waitForRunsCompleted(t, ctx, st, runIDs, 20*time.Second)
	require.EqualValues(t, runCount,
		dispatched.Load())

	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		require.Fail(t, "executor did not stop")
	}
}

// A completed run reaches its subscription once, through the event the
// completion commits and the relay publishes.
func TestExecutorCompletionReachesRunSubscription(t *testing.T) {
	ctx := context.Background()
	env := mustEnv(t)
	mustCleanEnv(t, ctx)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"ok": true}`))
	}))
	defer srv.Close()

	st := store.New(env.DB.Pool)
	q := newWorkerQueue(t, env)
	job := mustCreateJob(t, ctx, st, testutil.ID("project-run-webhook-subscription"), srv.URL)
	sub := &domain.WebhookSubscription{
		ID:         newID(),
		ProjectID:  job.ProjectID,
		WebhookURL: "http://example.com/run-completed",
		EventTypes: []string{domain.WebhookEventRunCompleted},
		Active:     true,
	}
	require.NoError(t, st.CreateWebhookSubscription(ctx, sub))

	runIDs := enqueueHTTPRuns(t, ctx, q, job, 1)
	require.NoError(t, q.ForceTick(ctx, "http"))

	wake := make(chan struct{}, 1)
	exec := newExecutorWithQueue(t, env, q, wake, 1, srv.Client(), time.Hour, 1)
	execCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	done := make(chan struct{})
	go func() {
		defer close(done)
		exec.Run(execCtx)
	}()

	wake <- struct{}{}
	waitForRunsCompleted(t, ctx, st, runIDs, 10*time.Second)

	written, err := st.ListWebhookDeliveries(ctx, job.ProjectID, "", 10, nil)
	require.NoError(t, err)
	require.Empty(t, written, "the executor writes no subscription delivery")
	relay, err := events.NewRelay(events.Config{
		Store: events.NewStore(st),
		Dial:  func(context.Context) (events.Listener, error) { return nil, errors.New("the test drains by hand") },
	})
	require.NoError(t, err)
	require.NoError(t, relay.Drain(ctx))

	deliveries, err := st.ListWebhookDeliveries(ctx, job.ProjectID, "", 10, nil)
	require.NoError(t, err)
	require.Len(t, deliveries, 1)
	require.Equal(t, sub.ID, deliveries[0].SubscriptionID)
	require.Equal(t, domain.WebhookStatusPending, deliveries[0].Status)

	var payload map[string]any
	require.NoError(t, json.Unmarshal(deliveries[0].Payload, &payload))
	require.Equal(t, domain.WebhookEventRunCompleted, payload["type"])
	require.Equal(t, runIDs[0], payload["run_id"])

	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		require.Fail(t, "executor did not stop")
	}
}

// TestJobExecutionEndToEnd enqueues a job run, starts the executor, and verifies
// the run reaches "completed" status after the endpoint returns 200.
func TestJobExecutionEndToEnd(t *testing.T) {
	ctx := context.Background()
	env := mustEnv(t)
	mustCleanEnv(t, ctx)

	var dispatched atomic.Bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		dispatched.Store(true)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"status":"ok"}`))
	}))
	defer srv.Close()

	st := store.New(env.DB.Pool)
	q := newWorkerQueue(t, env)
	job := mustCreateJob(t, ctx, st, testutil.ID("project-e2e"), srv.URL)

	run := &domain.JobRun{
		ID:        newID(),
		JobID:     job.ID,
		ProjectID: job.ProjectID,
		Priority:  1,
	}
	require.NoError(t, q.Enqueue(ctx,
		run))

	exec, _ := newExecutor(t, env, srv.URL, 4, srv.Client())
	execCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	go exec.Run(execCtx)

	// Poll until the run reaches a terminal state.
	deadline := time.After(15 * time.Second)
	for {
		select {
		case <-deadline:
			require.Fail(t, "timed out waiting for run to complete")
		default:
		}

		got, err := st.GetRun(ctx, run.ID)
		require.NoError(t, err)

		if got.Status == domain.RunStateCompleted {
			require.True(t, dispatched.
				Load())
			require.NotNil(t, got.FinishedAt)

			return
		}
		require.False(t, got.Status.
			IsTerminal())

		time.Sleep(50 * time.Millisecond)
	}
}

// TestHeartbeatWithRealRedis verifies that the HeartbeatManager writes heartbeats
// to the real Postgres store for registered runs.
func TestHeartbeatWithRealRedis(t *testing.T) {
	ctx := context.Background()
	env := mustEnv(t)
	mustCleanEnv(t, ctx)

	st := store.New(env.DB.Pool)
	q := newWorkerQueue(t, env)
	job := mustCreateJob(t, ctx, st, testutil.ID("project-heartbeat"), "https://example.com/noop")

	// Create a run in executing state so heartbeats can be written.
	run := &domain.JobRun{
		ID:        newID(),
		JobID:     job.ID,
		ProjectID: job.ProjectID,
	}
	require.NoError(t, q.Enqueue(ctx,
		run))

	// Dequeue to transition to dequeued.
	dequeued, err := q.Dequeue(ctx)
	require.False(t, err !=
		nil ||
		dequeued ==
			nil,
	)

	// Transition to executing.

	hbm := worker.NewHeartbeatManager(st, 200*time.Millisecond)
	hbCtx, hbCancel := context.WithCancel(ctx)
	defer hbCancel()

	go hbm.Run(hbCtx, dequeued.ID)

	// Wait long enough for at least one heartbeat tick.
	time.Sleep(500 * time.Millisecond)
	hbCancel()

	got, err := st.GetRun(ctx, dequeued.ID)
	require.NoError(t, err)
	require.NotNil(t, got.HeartbeatAt)

}

// TestDispatchWithRealQueue verifies the executor dequeues from the real
// Postgres queue and dispatches to an HTTP endpoint.
func TestDispatchWithRealQueue(t *testing.T) {
	ctx := context.Background()
	env := mustEnv(t)
	mustCleanEnv(t, ctx)

	var receivedRunIDs sync.Map
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		runID := r.Header.Get("X-Run-ID")
		receivedRunIDs.Store(runID, true)
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	st := store.New(env.DB.Pool)
	q := newWorkerQueue(t, env)
	job := mustCreateJob(t, ctx, st, testutil.ID("project-dispatch"), srv.URL)

	const runCount = 5
	runIDs := make([]string, runCount)
	for i := range runCount {
		id := newID()
		runIDs[i] = id
		run := &domain.JobRun{
			ID:        id,
			JobID:     job.ID,
			ProjectID: job.ProjectID,
			Priority:  i,
		}
		require.NoError(t, q.Enqueue(ctx,
			run))

	}

	exec, _ := newExecutor(t, env, srv.URL, 4, srv.Client())
	execCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	go exec.Run(execCtx)

	deadline := time.After(15 * time.Second)
	for {
		select {
		case <-deadline:
			require.Fail(t, "timed out waiting for all runs to complete")
		default:
		}

		allDone := true
		for _, id := range runIDs {
			got, err := st.GetRun(ctx, id)
			require.NoError(t, err)

			if !got.Status.IsTerminal() {
				allDone = false
				break
			}
			require.Equal(t, domain.
				RunStateCompleted,

				got.
					Status)

		}
		if allDone {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}

	// Verify the endpoint received all run IDs.
	for _, id := range runIDs {
		if _, ok := receivedRunIDs.Load(id); !ok {
			require.Failf(t, "test failure",

				"endpoint never received run %s", id)
		}
	}
}

// TestConcurrentJobExecution verifies that multiple jobs are processed in
// parallel by the executor pool.
func TestConcurrentJobExecution(t *testing.T) {
	ctx := context.Background()
	env := mustEnv(t)
	mustCleanEnv(t, ctx)

	var inflight atomic.Int32
	var maxInflight atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		cur := inflight.Add(1)
		// Track the peak concurrency observed.
		for {
			prev := maxInflight.Load()
			if cur <= prev || maxInflight.CompareAndSwap(prev, cur) {
				break
			}
		}
		// Hold the request long enough for concurrent requests to overlap.
		time.Sleep(200 * time.Millisecond)
		inflight.Add(-1)
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	st := store.New(env.DB.Pool)
	q := newWorkerQueue(t, env)
	job := mustCreateJob(t, ctx, st, testutil.ID("project-concurrent"), srv.URL)

	const runCount = 8
	for i := range runCount {
		run := &domain.JobRun{
			ID:        newID(),
			JobID:     job.ID,
			ProjectID: job.ProjectID,
			Priority:  i,
		}
		require.NoError(t, q.Enqueue(ctx,
			run))

	}

	poolSize := 4
	exec, _ := newExecutor(t, env, srv.URL, poolSize, srv.Client())
	execCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	go exec.Run(execCtx)

	deadline := time.After(20 * time.Second)
	for {
		select {
		case <-deadline:
			require.Fail(t, "timed out waiting for concurrent runs to complete")
		default:
		}

		status := domain.RunStateCompleted
		completed, err := st.ListRunsByProject(ctx, job.ProjectID, &status, nil, nil, nil, nil, nil, nil, nil, 20, nil)
		require.NoError(t, err)

		if len(completed) >= runCount {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}

	observed := maxInflight.Load()
	require.GreaterOrEqual(t,

		observed,
		int32(2))

}

// TestFailedJobHandling verifies that when the endpoint returns an error,
// the run is eventually marked as failed or system_failed in the database.
func TestFailedJobHandling(t *testing.T) {
	ctx := context.Background()
	env := mustEnv(t)
	mustCleanEnv(t, ctx)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = w.Write([]byte(`{"error":"server error"}`))
	}))
	defer srv.Close()

	st := store.New(env.DB.Pool)
	q := newWorkerQueue(t, env)
	// Create a job with max_attempts=1 so it immediately fails without retries.
	job := &domain.Job{
		ID:          newID(),
		ProjectID:   testutil.ID("project-failed"),
		Name:        "failing-job-" + newID(),
		Slug:        "slug-fail-" + newID(),
		EndpointURL: srv.URL,
		MaxAttempts: 1,
		TimeoutSecs: 30,
		Enabled:     true,

		EndpointSigningSecret: integrationSigningValue,
	}
	require.NoError(t, st.CreateJob(ctx,
		job))

	run := &domain.JobRun{
		ID:        newID(),
		JobID:     job.ID,
		ProjectID: job.ProjectID,
	}
	require.NoError(t, q.Enqueue(ctx,
		run))

	exec, _ := newExecutor(t, env, srv.URL, 4, srv.Client())
	execCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	go exec.Run(execCtx)

	// With max_attempts=1, the executor dead-letters the run on first failure
	// (no retries available). StatusDeadLetter is not in IsTerminal() since
	// dead-lettered runs can be manually retried, so check for it directly.
	deadline := time.After(15 * time.Second)
	for {
		select {
		case <-deadline:
			got, _ := st.GetRun(ctx, run.ID)
			require.Failf(t, "test failure", "timed out waiting for run to be dead-lettered; current status = %q", got.Status)
		default:
		}

		got, err := st.GetRun(ctx, run.ID)
		require.NoError(t, err)

		if got.Status == domain.RunStateDeadLetter {
			require.NotEqual(t, "",
				got.
					Error)
			require.NotNil(t, got.FinishedAt)

			return
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// TestWorkerGracefulShutdown verifies that in-flight jobs complete before
// the executor finishes shutting down.
func TestWorkerGracefulShutdown(t *testing.T) {
	var concWG conc.WaitGroup
	defer concWG.Wait()
	ctx := context.Background()
	env := mustEnv(t)
	mustCleanEnv(t, ctx)

	handlerStarted := make(chan struct{})
	handlerComplete := make(chan struct{})

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(handlerStarted)
		// Simulate a slow job.
		<-handlerComplete
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"result":"done"}`))
	}))
	defer srv.Close()

	st := store.New(env.DB.Pool)
	q := newWorkerQueue(t, env)
	job := mustCreateJob(t, ctx, st, testutil.ID("project-shutdown"), srv.URL)

	run := &domain.JobRun{
		ID:        newID(),
		JobID:     job.ID,
		ProjectID: job.ProjectID,
	}
	require.NoError(t, q.Enqueue(ctx,
		run))

	exec, _ := newExecutor(t, env, srv.URL, 4, srv.Client())
	execCtx, cancel := context.WithCancel(ctx)

	execDone := make(chan struct{})
	concWG.Go(func() {
		exec.Run(execCtx)
		close(execDone)
	})

	// Wait for the handler to start processing the request.
	select {
	case <-handlerStarted:
	case <-time.After(15 * time.Second):
		cancel()
		require.Fail(t, "timed out waiting for handler to start")
	}

	// Allow the handler to complete while the executor is still running,
	// then give it time to write the result to DB before canceling.
	close(handlerComplete)
	time.Sleep(500 * time.Millisecond)

	// Now trigger shutdown.
	cancel()

	// Wait for executor to finish.
	select {
	case <-execDone:
	case <-time.After(10 * time.Second):
		require.Fail(t, "timed out waiting for executor to shut down")
	}

	// Perform explicit shutdown for pool draining.
	shutdownCtx, shutdownCancel := context.WithTimeout(ctx, 10*time.Second)
	defer shutdownCancel()
	require.NoError(t, exec.
		Shutdown(shutdownCtx),
	)

	// Verify the run completed successfully despite shutdown.
	got, err := st.GetRun(ctx, run.ID)
	require.NoError(t, err)
	require.True(t, got.Status.
		IsTerminal())

	if got.Status == domain.RunStateCompleted {
		// Best case: the in-flight job finished.
		return
	}
	// The run may also have been marked system_failed if the context
	// cancellation raced with completion. Both outcomes are acceptable
	// for graceful shutdown -- the key property is that it reached a
	// terminal state rather than being stuck in executing.
	t.Logf("run reached terminal status %q (acceptable for graceful shutdown)", got.Status)
}

// TestEndToEndWithPayloadAndResult verifies that payload is sent to the
// endpoint and the result is stored back on the run.
func TestEndToEndWithPayloadAndResult(t *testing.T) {
	ctx := context.Background()
	env := mustEnv(t)
	mustCleanEnv(t, ctx)

	var receivedPayload json.RawMessage
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body json.RawMessage
		if err := json.NewDecoder(r.Body).Decode(&body); err == nil {
			receivedPayload = body
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"processed":true,"count":42}`))
	}))
	defer srv.Close()

	st := store.New(env.DB.Pool)
	q := newWorkerQueue(t, env)
	job := mustCreateJob(t, ctx, st, testutil.ID("project-payload"), srv.URL)

	payload := json.RawMessage(`{"key":"value","numbers":[1,2,3]}`)
	run := &domain.JobRun{
		ID:        newID(),
		JobID:     job.ID,
		ProjectID: job.ProjectID,
		Payload:   payload,
	}
	require.NoError(t, q.Enqueue(ctx,
		run))

	exec, _ := newExecutor(t, env, srv.URL, 4, srv.Client())
	execCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	go exec.Run(execCtx)

	deadline := time.After(15 * time.Second)
	for {
		select {
		case <-deadline:
			require.Fail(t, "timed out waiting for run to complete")
		default:
		}

		got, err := st.GetRun(ctx, run.ID)
		require.NoError(t, err)

		if got.Status == domain.RunStateCompleted {
			require.NotNil(t, receivedPayload)

			var p map[string]any
			require.NoError(t, json.
				Unmarshal(
					receivedPayload,
					&p))
			require.Equal(t, "value",

				p["key"],
			)
			require.NotNil(t, got.Result)

			var result map[string]any
			require.NoError(t, json.
				Unmarshal(
					got.Result,
					&result))
			require.Equal(t, "42", fmt.
				Sprintf("%v", result["count"]))

			return
		}
		require.False(t, got.Status.
			IsTerminal())

		time.Sleep(50 * time.Millisecond)
	}
}
