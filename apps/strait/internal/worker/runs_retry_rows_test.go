package worker

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/deadletter"
	"strait/internal/domain"
)

func serverError() error { return &domain.EndpointError{StatusCode: 500, Body: "boom"} }

func TestRunsRetryRows(t *testing.T) {
	t.Parallel()

	t.Run("RUNS-099 max_attempts of 1 ends the run at the first failure and schedules no retry", func(t *testing.T) {
		t.Parallel()
		for name, errInput := range map[string]error{
			"server error": serverError(),
			"connection":   errors.New("dial tcp: connection refused"),
			"rate limited": &domain.EndpointError{StatusCode: 429, Body: "slow down"},
		} {
			t.Run(name, func(t *testing.T) {
				t.Parallel()
				store := &mockExecutorStore{}
				exec := newSnoozeTestExecutor(t, store, 0)

				run := testRun(1)
				run.Status = domain.RunStateRunning
				job := testJob("http://localhost", 1, 30)
				exec.handleFailure(context.Background(), run, job, executionPolicy{maxAttempts: 1, timeoutSecs: 30}, errInput, nil)

				calls := store.statusUpdates()
				requireNoStatusUpdateTo(t, calls, domain.RunStateQueued)
				requireStatusUpdateTo(t, calls, domain.RunStateDeadLetter)
				assert.Empty(t, store.scheduleRetries(), "no retry is scheduled")
			})
		}

		t.Run("an attempt timeout also ends the run", func(t *testing.T) {
			t.Parallel()
			store := &mockExecutorStore{}
			exec := newSnoozeTestExecutor(t, store, 0)

			run := testRun(1)
			run.Status = domain.RunStateRunning
			job := testJob("http://localhost", 1, 30)
			exec.handleTimeout(context.Background(), run, job, executionPolicy{maxAttempts: 1, timeoutSecs: 30}, nil)

			calls := store.statusUpdates()
			requireNoStatusUpdateTo(t, calls, domain.RunStateQueued)
			requireStatusUpdateTo(t, calls, domain.RunStateDeadLetter)
			assert.Empty(t, store.scheduleRetries())
		})
	})

	t.Run("RUNS-112 a 429 is retried on the policy delay with the next attempt number", func(t *testing.T) {
		t.Parallel()
		store := &mockExecutorStore{}
		exec := newSnoozeTestExecutor(t, store, 0)

		run := testRun(1)
		run.Status = domain.RunStateRunning
		job := testJob("http://localhost", 3, 30)
		policy := executionPolicy{
			maxAttempts: 3, timeoutSecs: 30,
			retry: domain.RetryPolicy{Backoff: domain.RetryBackoffExponential, InitialDelaySecs: 5, MaxDelaySecs: 3600},
		}
		before := time.Now()
		exec.handleFailure(context.Background(), run, job, policy,
			&domain.EndpointError{StatusCode: 429, Body: "rate limited"}, nil)

		queued := requireStatusUpdateTo(t, store.statusUpdates(), domain.RunStateQueued)
		assert.EqualValues(t, 2, queued.fields["attempt"])
		assert.NotContains(t, queued.fields, "failure_reason")

		scheduled := store.scheduleRetries()
		require.Len(t, scheduled, 1)
		assert.Equal(t, 2, scheduled[0].attempt)
		// The policy delay carries up to 20 percent jitter.
		assert.False(t, scheduled[0].at.Before(before.Add(4*time.Second)),
			"the retry waits about the policy's initial delay")
		assert.True(t, scheduled[0].at.Before(before.Add(7*time.Second)),
			"the retry does not wait much longer than the policy's initial delay")
	})

	t.Run("RUNS-112 the delay the endpoint asks for is a floor under the policy delay and the policy maximum caps it", func(t *testing.T) {
		t.Parallel()
		noJitter := 0
		for _, tc := range []struct {
			name       string
			retryAfter string
			policy     domain.RetryPolicy
			want       time.Duration
		}{
			{"a longer request holds the retry back", "600", domain.RetryPolicy{InitialDelaySecs: 5, MaxDelaySecs: 3600}, 10 * time.Minute},
			{"a shorter request leaves the policy delay", "1", domain.RetryPolicy{InitialDelaySecs: 60, MaxDelaySecs: 3600}, time.Minute},
			{"the policy maximum caps the request", "7200", domain.RetryPolicy{InitialDelaySecs: 5, MaxDelaySecs: 120}, 2 * time.Minute},
			{"a policy with no maximum caps the request at one hour", "86400", domain.RetryPolicy{Backoff: domain.RetryBackoffCustom, DelaysSecs: []int{5}}, time.Hour},
		} {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()
				server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
					w.Header().Set("Retry-After", tc.retryAfter)
					w.WriteHeader(http.StatusTooManyRequests)
				}))
				t.Cleanup(server.Close)
				policy := tc.policy
				policy.JitterPct = &noJitter
				store := &mockExecutorStore{}
				store.getJobFn = func(context.Context, string) (*domain.Job, error) {
					job := testJob(server.URL, 3, 30)
					job.RetryPolicy = &policy
					return job, nil
				}
				exec := newTestExecutor(t, store, &mockExecQueue{}, time.Hour, server.Client())

				before := time.Now()
				exec.execute(context.Background(), testRun(1))
				after := time.Now()

				scheduled := store.scheduleRetries()
				require.Len(t, scheduled, 1)
				assert.False(t, scheduled[0].at.Before(before.Add(tc.want)), "no sooner than %s, got %s", tc.want, scheduled[0].at.Sub(before))
				assert.False(t, scheduled[0].at.After(after.Add(tc.want)), "no later than %s, got %s", tc.want, scheduled[0].at.Sub(before))
			})
		}
	})

	t.Run("RUNS-119 the same error three times in a row ends the run as a poison pill", func(t *testing.T) {
		t.Parallel()
		threshold := 3
		store := &mockExecutorStore{}
		exec := newSnoozeTestExecutor(t, store, 0)
		job := testJob("http://localhost", 10, 30)
		job.PoisonPillThreshold = &threshold
		policy := executionPolicy{maxAttempts: 10, timeoutSecs: 30}

		run := testRun(1)
		run.Status = domain.RunStateRunning
		for attempt := 1; attempt <= 2; attempt++ {
			run.Attempt = attempt
			exec.handleFailure(context.Background(), run, job, policy, serverError(), nil)
			last := store.statusUpdates()[len(store.statusUpdates())-1]
			require.Equal(t, domain.RunStateQueued, last.to, "attempt %d is retried", attempt)
			run.Metadata = last.fields["metadata"].(map[string]string)
		}

		run.Attempt = 3
		exec.handleFailure(context.Background(), run, job, policy, serverError(), nil)
		last := requireLastStatusUpdateTo(t, store.statusUpdates(), domain.RunStateDeadLetter)
		assert.Contains(t, last.fields["error"], "poison pill detected (same error 3 times)")
	})

	t.Run("RUNS-119 a different error restarts the count", func(t *testing.T) {
		t.Parallel()
		threshold := 2
		store := &mockExecutorStore{}
		exec := newSnoozeTestExecutor(t, store, 0)
		job := testJob("http://localhost", 10, 30)
		job.PoisonPillThreshold = &threshold
		policy := executionPolicy{maxAttempts: 10, timeoutSecs: 30}

		run := testRun(1)
		run.Status = domain.RunStateRunning
		exec.handleFailure(context.Background(), run, job, policy, serverError(), nil)
		run.Metadata = store.statusUpdates()[0].fields["metadata"].(map[string]string)

		run.Attempt = 2
		exec.handleFailure(context.Background(), run, job, policy, &domain.EndpointError{StatusCode: 502, Body: "bad gateway"}, nil)
		last := requireLastStatusUpdateTo(t, store.statusUpdates(), domain.RunStateQueued)
		assert.Equal(t, "1", last.fields["metadata"].(map[string]string)["_error_hash_count"])
	})

	t.Run("RUNS-120 a retry raises priority by the job boost and never past 10", func(t *testing.T) {
		t.Parallel()
		for _, tc := range []struct {
			name           string
			priority       int
			boost          int
			wantPriority   int
			attempt        int
			err            error
			wantBoostField bool
		}{
			{"boost applies", 3, 2, 5, 1, serverError(), true},
			{"boost stops at the cap", 9, 5, 10, 1, serverError(), true},
			{"no boost on the last attempt", 3, 2, 0, 3, serverError(), false},
			{"no boost for a non-retryable error", 3, 2, 0, 1, &domain.EndpointError{StatusCode: 400, Body: "bad"}, false},
		} {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()
				store := &mockExecutorStore{}
				exec := newSnoozeTestExecutor(t, store, 0)
				run := testRun(tc.attempt)
				run.Status = domain.RunStateRunning
				run.Priority = tc.priority
				job := testJob("http://localhost", 3, 30)
				job.RetryPriorityBoost = tc.boost
				exec.handleFailure(context.Background(), run, job, executionPolicy{maxAttempts: 3, timeoutSecs: 30}, tc.err, nil)

				calls := store.statusUpdates()
				if tc.wantBoostField {
					assert.Equal(t, tc.wantPriority, requireRetryPriority(t, calls))
					return
				}
				for _, c := range calls {
					_, boosted := c.fields["priority"]
					assert.False(t, boosted, "no priority field on %s", c.to)
				}
			})
		}
	})

	t.Run("RUNS-123 R3 a retry that cannot be written leaves the run running and emits no retry", func(t *testing.T) {
		t.Parallel()
		store := &mockExecutorStore{
			updateRunStatusFn: func(context.Context, string, domain.RunStateName, domain.RunStateName, map[string]any) error {
				return errors.New("db down")
			},
		}
		exec := newSnoozeTestExecutor(t, store, 0)
		getEvents := collectEvents(exec)
		t.Cleanup(func() { close(exec.eventCh) })

		run := testRun(1)
		run.Status = domain.RunStateRunning
		job := testJob("http://localhost", 3, 30)
		handled := exec.handleFailure(context.Background(), run, job, executionPolicy{maxAttempts: 3, timeoutSecs: 30}, serverError(), nil)

		assert.False(t, handled, "the caller learns the retry was not written")
		calls := store.statusUpdates()
		require.Len(t, calls, 1, "one requeue attempt and no fallback terminal move")
		assert.Equal(t, domain.RunStateQueued, calls[0].to)
		assert.Contains(t, calls[0].fields, "next_retry_at", "the retry time is part of the requeue write")
		assert.Equal(t, 1, run.Attempt, "the attempt number does not advance")
		for _, ev := range getEvents() {
			assert.NotEqual(t, EventRetried, ev.Type)
			assert.NotEqual(t, EventDeadLettered, ev.Type)
		}
	})

	t.Run("RUNS-139 a call that times out on every attempt is retried until the last attempt and then ends", func(t *testing.T) {
		t.Parallel()
		const maxAttempts = 3
		store := &mockExecutorStore{}
		exec := newSnoozeTestExecutor(t, store, 0)
		job := testJob("http://localhost", maxAttempts, 1)
		policy := executionPolicy{maxAttempts: maxAttempts, timeoutSecs: 1}

		for attempt := 1; attempt <= maxAttempts; attempt++ {
			run := testRun(attempt)
			run.Status = domain.RunStateRunning
			exec.handleTimeout(context.Background(), run, job, policy, nil)
		}

		calls := store.statusUpdates()
		require.Len(t, calls, maxAttempts)
		for i := range maxAttempts - 1 {
			assert.Equal(t, domain.RunStateQueued, calls[i].to, "attempt %d is retried", i+1)
			assert.EqualValues(t, i+2, calls[i].fields["attempt"])
		}
		assert.Equal(t, domain.RunStateDeadLetter, calls[maxAttempts-1].to)
		assert.Equal(t, domain.FailureReasonJobError, calls[maxAttempts-1].fields["failure_reason"])
		assert.Len(t, store.scheduleRetries(), maxAttempts-1, "the last attempt schedules no retry")
	})
}

func TestRunsChainAndTerminalRows(t *testing.T) {
	t.Parallel()

	newChainedExecutor := func(t *testing.T, store *mockExecutorStore) (*Executor, *mockJobEnqueuer) {
		t.Helper()
		enqueuer := &mockJobEnqueuer{}
		lookup := &mockJobLookup{jobs: map[string]*domain.Job{"p/handler": {ID: "job-handler"}}}
		exec := newSnoozeTestExecutor(t, store, 0)
		exec.onCompleteTrigger = NewOnCompleteTrigger(nil, nil, lookup, enqueuer, nil)
		return exec, enqueuer
	}
	chainedJob := func() *domain.Job {
		job := testJob("http://localhost", 2, 30)
		job.ProjectID = "p"
		job.OnFailureTriggerJob = "handler"
		return job
	}

	t.Run("RUNS-147 the on-failure chain starts once when a run ends dead_letter", func(t *testing.T) {
		t.Parallel()
		exec, enqueuer := newChainedExecutor(t, &mockExecutorStore{})
		run := testRun(2)
		run.Status = domain.RunStateRunning
		exec.handleFailure(context.Background(), run, chainedJob(), executionPolicy{maxAttempts: 2, timeoutSecs: 30}, serverError(), nil)
		assert.Len(t, enqueuer.calls, 1)
	})

	t.Run("RUNS-147 the on-failure chain starts once when the last attempt times out", func(t *testing.T) {
		t.Parallel()
		exec, enqueuer := newChainedExecutor(t, &mockExecutorStore{})
		run := testRun(2)
		run.Status = domain.RunStateRunning
		exec.handleTimeout(context.Background(), run, chainedJob(), executionPolicy{maxAttempts: 2, timeoutSecs: 30}, nil)
		assert.Len(t, enqueuer.calls, 1)
	})

	t.Run("RUNS-147 a retried failure and a success start no on-failure chain", func(t *testing.T) {
		t.Parallel()
		exec, enqueuer := newChainedExecutor(t, &mockExecutorStore{})

		retried := testRun(1)
		retried.Status = domain.RunStateRunning
		exec.handleFailure(context.Background(), retried, chainedJob(), executionPolicy{maxAttempts: 2, timeoutSecs: 30}, serverError(), nil)

		ok := testRun(1)
		ok.Status = domain.RunStateRunning
		exec.handleSuccess(context.Background(), ok, chainedJob(), nil)

		assert.Empty(t, enqueuer.calls)
	})

	t.Run("RUNS-147 every failing final status starts the chain exactly once", func(t *testing.T) {
		t.Parallel()
		for _, status := range []domain.RunStateName{domain.RunStateFailed, domain.RunStateTimedOut, domain.RunStateDeadLetter} {
			enqueuer := &mockJobEnqueuer{}
			lookup := &mockJobLookup{jobs: map[string]*domain.Job{"p/handler": {ID: "job-handler"}}}
			oct := NewOnCompleteTrigger(nil, nil, lookup, enqueuer, nil)
			oct.MaybeTriggerOnFailure(context.Background(), &domain.JobRun{ProjectID: testProjectID, ID: "r", Status: status}, chainedJob(), "err")
			assert.Len(t, enqueuer.calls, 1, "status %s", status)
		}
	})

	t.Run("RUNS-266 a terminal move records run cost once and a retried attempt records none", func(t *testing.T) {
		t.Parallel()
		recorder := &countingRunCostRecorder{}
		store := &mockExecutorStore{}
		exec, _ := newChainedExecutor(t, store)
		exec.runCostRecorder = recorder

		retried := testRun(1)
		retried.Status = domain.RunStateRunning
		exec.handleFailure(context.Background(), retried, chainedJob(), executionPolicy{maxAttempts: 2, timeoutSecs: 30}, serverError(), nil)
		require.NoError(t, exec.costRecordWG.Wait(context.Background()))
		assert.EqualValues(t, 0, recorder.calls.Load(), "a retried attempt records no run cost")

		final := testRun(2)
		final.Status = domain.RunStateRunning
		exec.handleFailure(context.Background(), final, chainedJob(), executionPolicy{maxAttempts: 2, timeoutSecs: 30}, serverError(), nil)
		require.NoError(t, exec.costRecordWG.Wait(context.Background()))
		assert.EqualValues(t, 1, recorder.calls.Load(), "the terminal move records run cost once")
	})

	t.Run("RUNS-146 a run that ends failed records its cost once", func(t *testing.T) {
		t.Parallel()
		recorder := &countingRunCostRecorder{}
		exec, _ := newChainedExecutor(t, &mockExecutorStore{})
		exec.runCostRecorder = recorder
		run := testRun(2)
		run.Status = domain.RunStateRunning
		// A full dead-letter queue that rejects ends the run failed.
		queue := newFakeDLQStore()
		queue.perJob[run.ProjectID+":"+run.JobID] = 1
		exec.deadLetterCap = deadletter.NewCap(queue, deadletter.Limits{MaxPerJob: 1, Policy: deadletter.Reject}, nil)

		exec.handleFailure(context.Background(), run, chainedJob(), executionPolicy{maxAttempts: 2, timeoutSecs: 30}, serverError(), nil)
		require.NoError(t, exec.costRecordWG.Wait(context.Background()))

		require.Equal(t, domain.RunStateFailed, run.Status)
		assert.EqualValues(t, 1, recorder.calls.Load())
	})

	t.Run("RUNS-146 a run that ends timed_out records its cost once", func(t *testing.T) {
		t.Parallel()
		recorder := &countingRunCostRecorder{}
		store := &mockExecutorStore{}
		exec, _ := newChainedExecutor(t, store)
		exec.runCostRecorder = recorder
		run := testRun(1)
		run.Status = domain.RunStateRunning
		passed := time.Now().Add(-time.Second)
		run.DeadlineAt = &passed

		exec.handleTimeout(context.Background(), run, chainedJob(), executionPolicy{maxAttempts: 2, timeoutSecs: 30}, nil)
		require.NoError(t, exec.costRecordWG.Wait(context.Background()))

		requireLastStatusUpdateTo(t, store.statusUpdates(), domain.RunStateTimedOut)
		assert.EqualValues(t, 1, recorder.calls.Load())
	})

	t.Run("RUNS-266 a terminal write that fails records no cost and starts no chain", func(t *testing.T) {
		t.Parallel()
		recorder := &countingRunCostRecorder{}
		store := &mockExecutorStore{
			updateRunStatusFn: func(context.Context, string, domain.RunStateName, domain.RunStateName, map[string]any) error {
				return errors.New("db down")
			},
		}
		exec, enqueuer := newChainedExecutor(t, store)
		exec.runCostRecorder = recorder
		exec.terminalRetryTimeout = 50 * time.Millisecond

		final := testRun(2)
		final.Status = domain.RunStateRunning
		handled := exec.handleFailure(context.Background(), final, chainedJob(), executionPolicy{maxAttempts: 2, timeoutSecs: 30}, serverError(), nil)
		require.NoError(t, exec.costRecordWG.Wait(context.Background()))

		assert.False(t, handled)
		assert.EqualValues(t, 0, recorder.calls.Load())
		assert.Empty(t, enqueuer.calls)
	})
}

type countingRunCostRecorder struct{ calls atomic.Int32 }

func (r *countingRunCostRecorder) RecordRunCost(context.Context, string, string, bool) error {
	r.calls.Add(1)
	return nil
}

func TestRunsGateRequeueRows(t *testing.T) {
	t.Parallel()

	t.Run("RUNS-173 a run behind an open circuit waits behind the gate without using an attempt", func(t *testing.T) {
		t.Parallel()
		var called atomic.Int32
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			called.Add(1)
			w.WriteHeader(http.StatusOK)
		}))
		defer server.Close()

		retryAt := time.Now().UTC().Add(45 * time.Second)
		store := &mockExecutorStore{}
		store.getJobFn = func(context.Context, string) (*domain.Job, error) { return testJob(server.URL, 3, 5), nil }
		store.canDispatchFn = func(context.Context, string, time.Time) (bool, *time.Time, error) {
			return false, &retryAt, nil
		}
		q := &mockExecQueue{}
		exec := newTestExecutor(t, store, q, time.Hour, server.Client())

		exec.execute(context.Background(), testRun(1))

		assert.EqualValues(t, 0, called.Load(), "the endpoint is not called")
		assert.Len(t, q.gateParks(), 1)
		assert.Empty(t, store.statusUpdates(), "the attempt number does not advance")
	})

	t.Run("RUNS-173 a queue with no gates waits until the circuit's next probe, spending no snooze", func(t *testing.T) {
		t.Parallel()
		retryAt := time.Now().UTC().Add(45 * time.Second)
		store := &mockExecutorStore{}
		store.getJobFn = func(context.Context, string) (*domain.Job, error) {
			return testJob("http://example.com/endpoint", 3, 5), nil
		}
		store.canDispatchFn = func(context.Context, string, time.Time) (bool, *time.Time, error) {
			return false, &retryAt, nil
		}
		exec := newTestExecutor(t, store, &mockExecQueue{}, time.Hour, http.DefaultClient)
		exec.gates = nil

		exec.execute(context.Background(), testRun(1))

		calls := store.statusUpdates()
		require.Len(t, calls, 1)
		assert.Equal(t, domain.RunStateWaiting, calls[0].to)
		assert.NotContains(t, calls[0].fields, "attempt")
		assert.NotContains(t, calls[0].fields, "metadata")
		scheduled := store.scheduleRetries()
		require.Len(t, scheduled, 1)
		assert.True(t, scheduled[0].at.Equal(retryAt), "the run waits for the circuit's reopen time")
	})

	t.Run("RUNS-173 a run that meets a full bulkhead waits for its wake time without using an attempt", func(t *testing.T) {
		t.Parallel()
		var called atomic.Int32
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			called.Add(1)
			w.WriteHeader(http.StatusOK)
		}))
		defer server.Close()

		store := &mockExecutorStore{}
		store.getJobFn = func(context.Context, string) (*domain.Job, error) {
			job := testJob(server.URL, 3, 30)
			job.MaxConcurrency = 1
			return job, nil
		}
		exec := newTestExecutor(t, store, &mockExecQueue{}, time.Hour, server.Client())
		require.True(t, exec.bulkhead.TryAcquire("job-1", 1))

		exec.execute(context.Background(), testRun(1))

		assert.EqualValues(t, 0, called.Load())
		calls := store.statusUpdates()
		require.NotEmpty(t, calls)
		assert.Equal(t, domain.RunStateWaiting, calls[0].to)
		_, advanced := calls[0].fields["attempt"]
		assert.False(t, advanced)
	})
}
