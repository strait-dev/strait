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
	"strait/internal/worker"
)

// canceledBeforeSend cancels the run between its claim and its call.
type canceledBeforeSend struct{ *store.Queries }

func (s canceledBeforeSend) RecordCallSent(ctx context.Context, scope store.ProjectScope, runID string, claim int64, via store.CallVia) (bool, error) {
	if _, err := s.BulkCancelRuns(ctx, []string{runID}, time.Now(), "stop"); err != nil {
		return false, err
	}
	return s.Queries.RecordCallSent(ctx, scope, runID, claim, via)
}

type roundTripper func(*http.Request) (*http.Response, error)

func (f roundTripper) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

// A run is charged if a call of it went out, however it ends, and not otherwise.
func TestExecutorChargesARunOnlyForACallItSent(t *testing.T) {
	ctx := context.Background()
	env := mustEnv(t)

	// call runs one job once through an executor and returns the finished run
	// and the number of cost rows it left.
	call := func(t *testing.T, job *domain.Job, st worker.ExecutorStore, client *http.Client) (*domain.JobRun, int) {
		t.Helper()
		q := newWorkerQueue(t, env)
		wake := make(chan struct{}, 1)
		pool := worker.NewPool(1)
		exec := worker.NewExecutor(worker.ExecutorConfig{
			Pool: pool, Queue: q, Wake: wake, Store: st, TxPool: env.DB.Pool, HTTPClient: client,
			PollInterval: 50 * time.Millisecond, HeartbeatInterval: time.Second, MaxDequeueBatchSize: 1,
			JWTSigningKey: integrationRunTokenKey,
		})
		runID := enqueueHTTPRuns(t, ctx, q, job, 1)[0]
		require.NoError(t, q.ForceTick(ctx, "http"))
		runCtx, stop := context.WithCancel(ctx)
		done := make(chan struct{})
		go func() {
			defer close(done)
			exec.Run(runCtx)
		}()
		t.Cleanup(func() {
			stop()
			<-done
			exec.CloseCache()
			_ = pool.Shutdown(context.Background())
		})

		queries := store.New(env.DB.Pool)
		var run *domain.JobRun
		require.Eventually(t, func() bool {
			got, err := queries.GetRun(ctx, runID)
			run = got
			return err == nil && got.Status.IsFinal()
		}, 20*time.Second, 25*time.Millisecond, "the run ends")

		var costs int
		require.NoError(t, env.DB.Pool.QueryRow(ctx, `
			SELECT (SELECT count(*) FROM billing_cost_events WHERE run_id = $1)
			     + (SELECT count(*) FROM run_cost_owed WHERE run_id = $1)`, runID).Scan(&costs))
		return run, costs
	}
	setup := func(t *testing.T, endpoint string, edit ...func(*domain.Job)) (*domain.Job, *store.Queries) {
		t.Helper()
		mustCleanEnv(t, ctx)
		st := store.New(env.DB.Pool)
		job := mustCreateJob(t, ctx, st, testutil.ID("project-charge-"+t.Name()), endpoint)
		for _, change := range edit {
			change(job)
			scope, err := store.NewProjectScope(job.ProjectID)
			require.NoError(t, err)
			require.NoError(t, st.UpdateJob(ctx, scope, job))
		}
		return job, st
	}
	var calls atomic.Int64
	answer := func(status int) *httptest.Server {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			calls.Add(1)
			w.WriteHeader(status)
		}))
		t.Cleanup(server.Close)
		return server
	}
	ok, busy := answer(http.StatusOK), answer(http.StatusTooManyRequests)
	once := func(job *domain.Job) { job.MaxAttempts = 1 }
	// The cloud metadata address stays blocked when private endpoints are allowed.
	const blocked = "http://169.254.169.254/run"

	t.Run("RUNS-299 a run canceled between its claim and its send is not charged", func(t *testing.T) {
		job, st := setup(t, ok.URL)
		before := calls.Load()

		run, costs := call(t, job, canceledBeforeSend{st}, loopbackHTTPClient())

		assert.Equal(t, domain.RunStateCanceled, run.Status)
		assert.Equal(t, before, calls.Load(), "nothing was sent")
		assert.Zero(t, costs)
	})

	t.Run("RUNS-300 a call the SSRF guard refused is not charged", func(t *testing.T) {
		job, st := setup(t, blocked, once)

		run, costs := call(t, job, st, loopbackHTTPClient())

		assert.Equal(t, domain.FailureReasonNonRetryable, run.FailureReason, run.Error)
		assert.Zero(t, costs)
	})

	t.Run("RUNS-300 a refused fallback keeps the charge of the primary call that went out", func(t *testing.T) {
		job, st := setup(t, busy.URL, once, func(job *domain.Job) { job.FallbackEndpointURL = blocked })
		before := calls.Load()

		_, costs := call(t, job, st, loopbackHTTPClient())

		assert.Equal(t, before+1, calls.Load())
		assert.Equal(t, 1, costs)
	})

	t.Run("RUNS-301 a run that ends system_error after its call went out is charged", func(t *testing.T) {
		job, st := setup(t, ok.URL, once)
		client := loopbackHTTPClient()
		send := client.Transport
		// The call reaches the endpoint, and the call's context ends before the answer is read.
		client.Transport = roundTripper(func(r *http.Request) (*http.Response, error) {
			response, err := send.RoundTrip(r)
			if err != nil {
				return nil, err
			}
			_ = response.Body.Close()
			return nil, context.Canceled
		})
		before := calls.Load()

		run, costs := call(t, job, st, client)

		assert.Equal(t, before+1, calls.Load())
		assert.Equal(t, domain.FailureReasonSystemError, run.FailureReason, run.Error)
		assert.Equal(t, 1, costs)
	})

	t.Run("RUNS-301 a run that completed is charged once", func(t *testing.T) {
		job, st := setup(t, ok.URL)

		run, costs := call(t, job, st, loopbackHTTPClient())

		assert.Equal(t, domain.RunStateCompleted, run.Status, run.Error)
		assert.Equal(t, 1, costs)
	})
}
