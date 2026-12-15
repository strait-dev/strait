package worker

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/dispatch"
	"strait/internal/dispatch/workertask"
	"strait/internal/domain"
)

// errorEndpoint answers every call with status and a declared error document, and counts them.
func errorEndpoint(t *testing.T, status int, document string) (*httptest.Server, *atomic.Int32) {
	t.Helper()
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		if document != "" {
			w.Header().Set("Content-Type", dispatch.DeclaredErrorContentType)
		}
		w.WriteHeader(status)
		_, _ = w.Write([]byte(document))
	}))
	t.Cleanup(server.Close)
	return server, &calls
}

func TestDeclaredErrorEndsTheAttempt(t *testing.T) {
	t.Parallel()

	const (
		final     = `{"type":"card_declined","message":"no funds","retry":false}`
		retryable = `{"type":"not_ready","retry":true,"retry_after_ms":90000}`
	)
	execute := func(t *testing.T, status int, document string, attempt int) (*mockExecutorStore, *domain.JobRun) {
		t.Helper()
		server, _ := errorEndpoint(t, status, document)
		fallback, fallbackCalls := errorEndpoint(t, http.StatusOK, "")
		job := testJob(server.URL, 3, 30)
		if document == final {
			// An answer the customer's code gave is not a reason to ask another endpoint.
			job.FallbackEndpointURL = fallback.URL
		}
		store := &mockExecutorStore{getJobFn: func(context.Context, string) (*domain.Job, error) { return job, nil }}
		run := testRun(attempt)
		newTestExecutor(t, store, &mockExecQueue{}, time.Hour, server.Client()).execute(context.Background(), run)
		assert.Zero(t, fallbackCalls.Load())
		return store, run
	}

	t.Run("RUNS-115 a declared error that is not retried ends the run failed at once", func(t *testing.T) {
		t.Parallel()
		store, run := execute(t, http.StatusTooManyRequests, final, 1)

		moves := store.statusUpdates()
		require.Len(t, moves, 1)
		assert.Equal(t, domain.RunStateFailed, moves[0].to)
		assert.Equal(t, domain.FailureReasonNonRetryable, moves[0].fields["failure_reason"])
		assert.Equal(t, "card_declined: no funds", moves[0].fields["error"])
		declared, _ := moves[0].fields["declared_error"].(*domain.DeclaredError)
		require.NotNil(t, declared)
		assert.Equal(t, "card_declined", declared.Type)
		assert.Equal(t, domain.RunStateFailed, run.Status)
	})

	t.Run("RUNS-116 a declared error that is retried follows the policy, not the status", func(t *testing.T) {
		t.Parallel()
		before := time.Now()
		store, _ := execute(t, http.StatusBadRequest, retryable, 1)

		move := requireLastStatusUpdateTo(t, store.statusUpdates(), domain.RunStateQueued)
		assert.EqualValues(t, 2, move.fields["attempt"])
		assert.NotNil(t, move.fields["declared_error"])
		retryAt, _ := move.fields["next_retry_at"].(time.Time)
		assert.GreaterOrEqual(t, retryAt.Sub(before), 90*time.Second, "the delay the error asked for is a floor")
	})

	t.Run("RUNS-116 a declared error that is retried ends dead_letter when the attempts are spent", func(t *testing.T) {
		t.Parallel()
		store, _ := execute(t, http.StatusBadRequest, retryable, 3)

		move := requireLastStatusUpdateTo(t, store.statusUpdates(), domain.RunStateDeadLetter)
		assert.Equal(t, domain.FailureReasonJobError, move.fields["failure_reason"])
		assert.NotNil(t, move.fields["declared_error"])
	})

	t.Run("RUNS-117 an error nobody declared follows the policy and then ends dead_letter", func(t *testing.T) {
		t.Parallel()
		store, _ := execute(t, http.StatusInternalServerError, "", 1)
		retried := requireLastStatusUpdateTo(t, store.statusUpdates(), domain.RunStateQueued)
		assert.NotContains(t, retried.fields, "declared_error")

		store, _ = execute(t, http.StatusInternalServerError, "", 3)
		ended := requireLastStatusUpdateTo(t, store.statusUpdates(), domain.RunStateDeadLetter)
		assert.NotContains(t, ended.fields, "declared_error")
	})

	for name, tc := range map[string]struct {
		output  string
		attempt int
		want    domain.RunStateName
	}{
		"RUNS-115 over the worker protocol": {final, 1, domain.RunStateFailed},
		"RUNS-116 over the worker protocol": {retryable, 1, domain.RunStateQueued},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			store := &mockExecutorStore{}
			exec := newTestExecutor(t, store, &mockExecQueue{}, time.Hour, nil)
			job := testJob("", 3, 30)
			run := testRun(tc.attempt)

			status, written := exec.applyWorkerRunResult(context.Background(), run, job, defaultExecutionPolicy(job).forRun(run),
				workertask.Result{Status: workertask.StatusDeclared, Output: []byte(tc.output)})

			assert.True(t, written)
			assert.Equal(t, domain.WorkerTaskStatusFailed, status)
			move := requireLastStatusUpdateTo(t, store.statusUpdates(), tc.want)
			assert.NotNil(t, move.fields["declared_error"])
		})
	}
}

func TestGiveUpAfter(t *testing.T) {
	t.Parallel()

	job := func() *domain.Job {
		j := testJob("http://localhost", 10, 30)
		j.RetryPolicy = &domain.RetryPolicy{Backoff: domain.RetryBackoffFixed, InitialDelaySecs: 10, JitterPct: new(0), GiveUpAfterSecs: 60}
		return j
	}
	failedFirst := func(ago time.Duration) *domain.JobRun {
		run := testRun(2)
		since := time.Now().Add(-ago)
		run.RetryingSince = &since
		return run
	}

	t.Run("RUNS-107 a failure past the limit ends the run with attempts left", func(t *testing.T) {
		t.Parallel()
		store := &mockExecutorStore{}
		exec := newTestExecutor(t, store, &mockExecQueue{}, time.Hour, nil)
		run, j := failedFirst(55*time.Second), job()

		exec.handleFailure(context.Background(), run, j, defaultExecutionPolicy(j).forRun(run), serverError(), nil)

		move := requireLastStatusUpdateTo(t, store.statusUpdates(), domain.RunStateDeadLetter)
		assert.Equal(t, domain.FailureReasonJobError, move.fields["failure_reason"])
		assert.Contains(t, move.fields["error"], "gave up")
	})

	t.Run("RUNS-107 a timeout past the limit ends the run with attempts left", func(t *testing.T) {
		t.Parallel()
		store := &mockExecutorStore{}
		exec := newTestExecutor(t, store, &mockExecQueue{}, time.Hour, nil)
		run, j := failedFirst(55*time.Second), job()

		exec.handleTimeout(context.Background(), run, j, defaultExecutionPolicy(j).forRun(run), nil)

		move := requireLastStatusUpdateTo(t, store.statusUpdates(), domain.RunStateDeadLetter)
		assert.Contains(t, move.fields["error"], "gave up")
	})

	t.Run("RUNS-107 a failure inside the limit is retried and keeps the first start", func(t *testing.T) {
		t.Parallel()
		store := &mockExecutorStore{}
		exec := newTestExecutor(t, store, &mockExecQueue{}, time.Hour, nil)
		run, j := failedFirst(20*time.Second), job()

		exec.handleFailure(context.Background(), run, j, defaultExecutionPolicy(j).forRun(run), serverError(), nil)

		move := requireLastStatusUpdateTo(t, store.statusUpdates(), domain.RunStateQueued)
		since, _ := move.fields["retrying_since"].(time.Time)
		assert.WithinDuration(t, *run.RetryingSince, since, 0)
	})

	t.Run("RUNS-107 the limit is judged on the clock of the database", func(t *testing.T) {
		t.Parallel()
		store := &mockExecutorStore{}
		exec := newTestExecutor(t, store, &mockExecQueue{}, time.Hour, nil)
		run, j := testRun(2), job()
		// This process is an hour behind the database that stamped the run.
		now := time.Now()
		run.Clock = domain.ClockSample{Database: now.Add(time.Hour), Process: now}
		since := now.Add(time.Hour - 20*time.Second)
		run.RetryingSince = &since

		exec.handleFailure(context.Background(), run, j, defaultExecutionPolicy(j).forRun(run), serverError(), nil)
		requireLastStatusUpdateTo(t, store.statusUpdates(), domain.RunStateQueued)
	})
}

func TestDeadlineOnEveryAttempt(t *testing.T) {
	t.Parallel()

	// call runs one attempt against endpoints that keep the deadline header, with an attempt
	// timeout of 30 seconds.
	call := func(t *testing.T, primaryStatus int, change func(*domain.JobRun)) (headers []string, store *mockExecutorStore) {
		t.Helper()
		var mu sync.Mutex
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			mu.Lock()
			defer mu.Unlock()
			headers = append(headers, r.Header.Get(dispatch.HeaderDeadline))
			if r.URL.Path == "/primary" {
				w.WriteHeader(primaryStatus)
			}
		}))
		t.Cleanup(server.Close)
		job := testJob(server.URL+"/primary", 3, 30)
		job.FallbackEndpointURL = server.URL + "/fallback"
		store = &mockExecutorStore{getJobFn: func(context.Context, string) (*domain.Job, error) { return job, nil }}
		run := testRun(1)
		change(run)
		newTestExecutor(t, store, &mockExecQueue{}, time.Hour, server.Client()).execute(context.Background(), run)
		mu.Lock()
		defer mu.Unlock()
		return headers, store
	}
	parse := func(t *testing.T, header string) time.Time {
		t.Helper()
		at, err := time.Parse(dispatch.DeadlineFormat, header)
		require.NoError(t, err)
		return at
	}

	t.Run("RUNS-232 an attempt carries its end when the run has no deadline", func(t *testing.T) {
		t.Parallel()
		headers, _ := call(t, http.StatusOK, func(*domain.JobRun) {})
		require.Len(t, headers, 1)
		assert.WithinDuration(t, time.Now().Add(30*time.Second), parse(t, headers[0]), 5*time.Second)
	})

	t.Run("RUNS-232 the fallback too carries the run deadline when that is earlier", func(t *testing.T) {
		t.Parallel()
		deadline := time.Now().Add(20 * time.Second)
		headers, _ := call(t, http.StatusTooManyRequests, func(run *domain.JobRun) { run.DeadlineAt = &deadline })
		require.Len(t, headers, 2)
		for _, header := range headers {
			assert.WithinDuration(t, deadline, parse(t, header), 50*time.Millisecond)
		}
	})

	t.Run("RUNS-232 the header is a time of the database clock", func(t *testing.T) {
		t.Parallel()
		now := time.Now()
		deadline := now.Add(time.Hour + 20*time.Second)
		headers, _ := call(t, http.StatusOK, func(run *domain.JobRun) {
			run.Clock = domain.ClockSample{Database: now.Add(time.Hour), Process: now}
			run.DeadlineAt = &deadline
		})
		require.Len(t, headers, 1)
		assert.WithinDuration(t, deadline, parse(t, headers[0]), 50*time.Millisecond)
	})

	t.Run("DISP-081 a run past its deadline ends timed_out and sends nothing", func(t *testing.T) {
		t.Parallel()
		passed := time.Now().Add(-time.Second)
		headers, store := call(t, http.StatusOK, func(run *domain.JobRun) { run.DeadlineAt = &passed })
		assert.Empty(t, headers)
		requireLastStatusUpdateTo(t, store.statusUpdates(), domain.RunStateTimedOut)
	})
}
