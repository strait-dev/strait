//go:build integration

package worker_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
	"strait/internal/testutil/tasks"
	"strait/internal/worker"
)

// newDispatchNode builds one engine node: its own executor, caches, and store
// handle over the shared database. Nodes share nothing but Postgres and Redis.
func newDispatchNode(t *testing.T, env *testutil.TestEnv, client *http.Client) *worker.Executor {
	t.Helper()
	pool := worker.NewPool(2)
	exec := worker.NewExecutor(worker.ExecutorConfig{
		Pool:               pool,
		Queue:              newWorkerQueue(t, env),
		Store:              store.New(env.DB.Pool),
		TxPool:             env.DB.Pool,
		HTTPClient:         client,
		PollInterval:       time.Hour,
		HeartbeatInterval:  time.Hour,
		WebhookMaxAttempts: 1,
		JWTSigningKey:      integrationRunTokenKey,
	})
	t.Cleanup(func() {
		exec.CloseCache()
		_ = pool.Shutdown(context.Background())
	})
	return exec
}

// dequeuedRun enqueues a run for job and moves it to running, the state the
// executor expects when it is handed a claimed run.
func dequeuedRun(tb testing.TB, env *testutil.TestEnv, job *domain.Job) *domain.JobRun {
	tb.Helper()
	ctx := context.Background()
	q := newWorkerQueue(tb, env)
	run := &domain.JobRun{ID: newID(), JobID: job.ID, ProjectID: job.ProjectID}
	require.NoError(tb, q.Enqueue(ctx, run))
	require.NoError(tb, store.New(env.DB.Pool).UpdateRunStatus(ctx, run.ID, domain.RunStateQueued, domain.RunStateRunning, nil))
	run.Status = domain.RunStateRunning
	run.Attempt = 1
	return run
}

func runStatus(t *testing.T, st *store.Queries, id string) domain.RunStateName {
	t.Helper()
	got, err := st.GetRun(context.Background(), id)
	require.NoError(t, err)
	return got.Status
}

// gateOf returns the gate a parked run is held behind, or "" for a run that is
// not held behind one.
func gateOf(t *testing.T, env *testutil.TestEnv, runID string) string {
	t.Helper()
	var gate string
	require.NoError(t, env.DB.Pool.QueryRow(context.Background(), `
		SELECT COALESCE((SELECT gate FROM run_parked WHERE run_id = $1 AND released_at IS NULL), '')`,
		runID).Scan(&gate))
	return gate
}

func newSingleAttemptJob(t *testing.T, env *testutil.TestEnv, st *store.Queries, projectID, endpoint string) *domain.Job {
	t.Helper()
	job := mustCreateJob(t, context.Background(), st, projectID, endpoint)
	_, err := env.DB.Pool.Exec(context.Background(), `UPDATE jobs SET max_attempts = 1, timeout_secs = 5 WHERE id = $1`, job.ID)
	require.NoError(t, err)
	job.MaxAttempts = 1
	job.TimeoutSecs = 5
	return job
}

func TestDISP123_CircuitStateIsSharedAcrossEngineNodes(t *testing.T) {
	ctx := context.Background()
	env := mustEnv(t)
	mustCleanEnv(t, ctx)

	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer srv.Close()

	st := store.New(env.DB.Pool)
	job := newSingleAttemptJob(t, env, st, testutil.ID("project-two-nodes"), srv.URL)
	nodeOne := newDispatchNode(t, env, srv.Client())
	nodeTwo := newDispatchNode(t, env, srv.Client())

	// Node 1 sees the endpoint fail until its circuit opens (default threshold 5).
	for range 5 {
		nodeOne.ExecuteForTest(ctx, dequeuedRun(t, env, job))
	}
	require.EqualValues(t, 5, hits.Load())
	key := worker.EndpointStateKeyForTest(job.ProjectID, job.EnvironmentID, job.EndpointURL)
	allowed, _, err := st.CanDispatchEndpoint(ctx, key, time.Now().UTC())
	require.NoError(t, err)
	require.False(t, allowed, "the circuit must be open after five failures")

	t.Run("DISP-123 a circuit opened by node 1 blocks calls from node 2", func(t *testing.T) {
		run := dequeuedRun(t, env, job)
		nodeTwo.ExecuteForTest(ctx, run)

		assert.EqualValues(t, 5, hits.Load(), "node 2 must not call the endpoint")
		assert.Equal(t, domain.RunStateQueued, runStatus(t, st, run.ID), "the run waits for the circuit instead of failing")
		assert.Equal(t, key, gateOf(t, env, run.ID))
	})

	t.Run("DISP-154 a circuit opened for project A does not block project B on the same URL", func(t *testing.T) {
		other := newSingleAttemptJob(t, env, st, testutil.ID("project-other-tenant"), srv.URL)
		run := dequeuedRun(t, env, other)
		nodeTwo.ExecuteForTest(ctx, run)

		assert.EqualValues(t, 6, hits.Load(), "project B's call is made: the circuit key is scoped by project")
	})
}

func TestStraitV2Plan14_UnhealthyEndpointRecovers(t *testing.T) {
	ctx := context.Background()
	env := mustEnv(t)
	mustCleanEnv(t, ctx)

	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	st := store.New(env.DB.Pool)
	job := newSingleAttemptJob(t, env, st, testutil.ID("project-recovery"), srv.URL)
	key := worker.EndpointStateKeyForTest(job.ProjectID, job.EnvironmentID, job.EndpointURL)
	node := newDispatchNode(t, env, srv.Client())
	var held string

	// Pool exhaustion drove the score down: record failures until it is unhealthy.
	scorer := worker.NewHealthScorer(st, worker.WithHealthProbeCooldown(time.Minute))
	for range 60 {
		_, err := scorer.RecordResult(ctx, worker.DispatchResult{EndpointURL: key, Success: false, JobTimeoutMs: 5000})
		require.NoError(t, err)
	}
	score, allowed, err := scorer.CheckHealth(ctx, key)
	require.NoError(t, err)
	require.False(t, allowed, "score %.1f must be unhealthy", score.HealthScore)

	t.Run("strait-v2-plan#14 inside the cooldown the endpoint gets no traffic and the run waits", func(t *testing.T) {
		run := dequeuedRun(t, env, job)
		node.ExecuteForTest(ctx, run)

		assert.Zero(t, hits.Load())
		assert.Equal(t, domain.RunStateQueued, runStatus(t, st, run.ID))
		assert.Equal(t, key, gateOf(t, env, run.ID))
		held = run.ID
	})

	t.Run("strait-v2-plan#14 after the cooldown one probe reaches the endpoint across nodes", func(t *testing.T) {
		_, err := env.DB.Pool.Exec(ctx, `UPDATE endpoint_health_scores SET updated_at = NOW() - interval '10 minutes' WHERE endpoint_url = $1`, key)
		require.NoError(t, err)

		nodes := []*worker.Executor{node, newDispatchNode(t, env, srv.Client()), newDispatchNode(t, env, srv.Client())}
		for _, n := range nodes {
			n.ExecuteForTest(ctx, dequeuedRun(t, env, job))
		}
		// The first node to claim the probe sends it and, on success, reopens the
		// endpoint as degraded; the others see either the closed or the reopened
		// endpoint. What must hold is that the endpoint recovered and was called.
		assert.GreaterOrEqual(t, hits.Load(), int32(1), "the probe must reach the endpoint")
	})

	t.Run("strait-v2-plan#14 a successful probe reopens the endpoint for the runs behind it", func(t *testing.T) {
		before := hits.Load()
		run := dequeuedRun(t, env, job)
		node.ExecuteForTest(ctx, run)

		_, allowed, err := scorer.CheckHealth(ctx, key)
		require.NoError(t, err)
		assert.True(t, allowed, "the endpoint is open again")
		assert.Equal(t, before+1, hits.Load(), "the next run is dispatched, not snoozed")
		assert.Equal(t, domain.RunStateCompleted, runStatus(t, st, run.ID))
	})

	t.Run("strait-v2-plan#14 DISP-126 the run held during the outage is released and completes", func(t *testing.T) {
		q := newWorkerQueue(t, env)
		_, err := q.DequeueN(ctx, 10) // registers this consumer before the release sends
		require.NoError(t, err)
		released, err := q.ReleaseGatedRuns(ctx)
		require.NoError(t, err)
		require.EqualValues(t, 1, released)
		require.NoError(t, q.ForceTick(ctx, "http"))
		claimed, err := q.DequeueN(ctx, 10)
		require.NoError(t, err)

		var found bool
		for i := range claimed {
			if claimed[i].ID == held {
				found = true
				node.ExecuteForTest(ctx, &claimed[i])
			}
		}
		require.True(t, found, "the released run is claimable")
		assert.Equal(t, domain.RunStateCompleted, runStatus(t, st, held))
	})
}

func TestClaimEndpointHealthProbe_OnePerCooldown(t *testing.T) {
	ctx := context.Background()
	env := mustEnv(t)
	mustCleanEnv(t, ctx)
	st := store.New(env.DB.Pool)

	key := worker.EndpointStateKeyForTest(testutil.ID("project-probe"), "", "https://example.com/probe")
	_, err := st.AtomicRecordHealthResult(ctx, key, 0, 1, 0, 0, 0.1, 0.5, 0.3, 0.2, 0)
	require.NoError(t, err)

	t.Run("a fresh row admits no probe", func(t *testing.T) {
		ok, err := st.ClaimEndpointHealthProbe(ctx, key, time.Minute)
		require.NoError(t, err)
		assert.False(t, ok)
	})

	t.Run("an unknown endpoint admits no probe", func(t *testing.T) {
		ok, err := st.ClaimEndpointHealthProbe(ctx, worker.EndpointStateKeyForTest(testutil.ID("project-probe"), "", "https://example.com/none"), time.Minute)
		require.NoError(t, err)
		assert.False(t, ok)
	})

	t.Run("after the cooldown exactly one of many concurrent callers wins", func(t *testing.T) {
		_, err := env.DB.Pool.Exec(ctx, `UPDATE endpoint_health_scores SET updated_at = NOW() - interval '1 hour' WHERE endpoint_url = $1`, key)
		require.NoError(t, err)

		var wins atomic.Int32
		done := make(chan struct{})
		for range 16 {
			go func() {
				defer func() { done <- struct{}{} }()
				ok, claimErr := st.ClaimEndpointHealthProbe(ctx, key, time.Minute)
				if claimErr == nil && ok {
					wins.Add(1)
				}
			}()
		}
		for range 16 {
			<-done
		}
		assert.EqualValues(t, 1, wins.Load())
	})
}

func TestDISP160_NoTransactionIsOpenWhileCustomerCodeRuns(t *testing.T) {
	ctx := context.Background()
	env := mustEnv(t)
	mustCleanEnv(t, ctx)

	// openTransactions counts backends holding a transaction open and waiting on
	// the client, the state a transaction is in while the engine does something
	// else. A statement running right now is not counted.
	openTransactions := func() int {
		var n int
		err := env.DB.Pool.QueryRow(ctx, `
			SELECT count(*) FROM pg_stat_activity
			WHERE datname = current_database()
			  AND pid <> pg_backend_pid()
			  AND state IN ('idle in transaction', 'idle in transaction (aborted)')`).Scan(&n)
		require.NoError(t, err)
		return n
	}

	var samples, offending atomic.Int32
	handler := func(status int) http.HandlerFunc {
		return func(w http.ResponseWriter, _ *http.Request) {
			// Sample for the whole time the customer code is "running".
			deadline := time.Now().Add(300 * time.Millisecond)
			for time.Now().Before(deadline) {
				samples.Add(1)
				if openTransactions() > 0 {
					offending.Add(1)
				}
				time.Sleep(20 * time.Millisecond)
			}
			w.WriteHeader(status)
		}
	}

	st := store.New(env.DB.Pool)
	for name, status := range map[string]int{"success": http.StatusOK, "failure": http.StatusInternalServerError} {
		t.Run("DISP-160 an HTTP call that ends in "+name+" runs with no transaction open", func(t *testing.T) {
			srv := httptest.NewServer(handler(status))
			defer srv.Close()
			job := newSingleAttemptJob(t, env, st, testutil.ID("project-tx-"+name), srv.URL)
			node := newDispatchNode(t, env, srv.Client())

			samples.Store(0)
			offending.Store(0)
			node.ExecuteForTest(ctx, dequeuedRun(t, env, job))

			require.Greater(t, samples.Load(), int32(5), "the customer code must have run long enough to sample")
			assert.Zero(t, offending.Load(), "a transaction was open while customer code ran")
		})
	}

	t.Run("DISP-160 a run taken through the dequeue loop holds no transaction during the call", func(t *testing.T) {
		srv := httptest.NewServer(handler(http.StatusOK))
		defer srv.Close()
		job := mustCreateJob(t, ctx, st, testutil.ID("project-tx-loop"), srv.URL)
		q := newWorkerQueue(t, env)
		runIDs := enqueueHTTPRuns(t, ctx, q, job, 1)
		require.NoError(t, q.ForceTick(ctx, "http"))

		samples.Store(0)
		offending.Store(0)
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
		waitForRunsCompleted(t, ctx, st, runIDs, 20*time.Second)

		require.Greater(t, samples.Load(), int32(5))
		assert.Zero(t, offending.Load(), "a transaction was open while customer code ran")
		cancel()
		<-done
	})
}

// Limits are checked when a run is asked for. A run that was admitted is
// dispatched however far over its project's quotas it has since become.
func TestRUNS211_QueuedRunOverQuotaStillDispatches(t *testing.T) {
	ctx := context.Background()
	env := mustEnv(t)
	mustCleanEnv(t, ctx)

	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	st := store.New(env.DB.Pool)
	projectID := testutil.ID("project-over-quota")
	job := mustCreateJob(t, ctx, st, projectID, srv.URL)
	_, err := env.DB.Pool.Exec(ctx, `
		INSERT INTO project_settings (project_id, max_queued_runs, max_running_runs) VALUES ($1, 1, 1)
		ON CONFLICT (project_id) DO UPDATE SET max_queued_runs = 1, max_running_runs = 1`, projectID)
	require.NoError(t, err)
	exec, q := newExecutor(t, env, srv.URL, 2, srv.Client())
	ids := make([]string, 3)
	for i := range ids {
		ids[i] = newID()
		require.NoError(t, q.Enqueue(ctx, &domain.JobRun{ID: ids[i], JobID: job.ID, ProjectID: projectID}))
	}

	execCtx, cancel := context.WithCancel(ctx)
	running := tasks.New(t)
	running.Go(func() { exec.Run(execCtx) })
	defer running.Wait()
	defer cancel()

	require.Eventually(t, func() bool {
		var completed int
		err := env.DB.Pool.QueryRow(ctx,
			`SELECT count(*) FROM runs WHERE id = ANY($1::uuid[]) AND state = 'completed'`, ids).Scan(&completed)
		return err == nil && completed == len(ids)
	}, 30*time.Second, 50*time.Millisecond, "every queued run is dispatched and completes")
	assert.EqualValues(t, len(ids), calls.Load())
}

// A cancel takes effect at once and does not interrupt an HTTP call: its answer is kept beside the attempt and
// changes nothing.
func TestDISP088_TheAnswerOfACanceledRunIsALateResult(t *testing.T) {
	ctx := context.Background()
	env := mustEnv(t)
	mustCleanEnv(t, ctx)
	st := store.New(env.DB.Pool)
	var runID string
	interrupted := make(chan bool, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		err := st.UpdateRunStatus(context.Background(), runID, domain.RunStateRunning, domain.RunStateCanceled,
			map[string]any{"finished_at": time.Now()})
		assert.NoError(t, err)
		interrupted <- r.Context().Err() != nil
		_, _ = w.Write([]byte(`{"charged":true}`))
	}))
	t.Cleanup(server.Close)
	job := mustCreateJob(t, ctx, st, testutil.ID("project-late"), server.URL)
	run, err := st.GetRun(ctx, dequeuedRun(t, env, job).ID)
	require.NoError(t, err)
	runID, run.ClaimGeneration = run.ID, 1

	newDispatchNode(t, env, loopbackHTTPClient()).ExecuteForTest(ctx, run)

	require.Len(t, interrupted, 1, "the call went out once")
	assert.False(t, <-interrupted)
	got, err := st.GetRun(ctx, runID)
	require.NoError(t, err)
	assert.Equal(t, domain.RunStateCanceled, got.Status)
	assert.Empty(t, got.Result)
	var late string
	var notes int
	require.NoError(t, env.DB.Pool.QueryRow(ctx, `
		SELECT (SELECT late_result::text FROM run_attempts WHERE run_id = $1 AND attempt_number = 1),
			(SELECT count(*) FROM run_events WHERE run_id = $1 AND type = 'late_result')`, runID).Scan(&late, &notes))
	assert.JSONEq(t, `{"status":"completed","result":{"charged":true}}`, late)
	assert.Equal(t, 1, notes)
}
