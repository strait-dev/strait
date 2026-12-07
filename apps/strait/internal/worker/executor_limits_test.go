package worker

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"strait/internal/domain"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type fakeRunAdmission struct {
	err      error
	admitted atomic.Int32
	released atomic.Int32
}

func (f *fakeRunAdmission) AdmitRun(context.Context, *domain.Job, *domain.JobRun) (func(), error) {
	f.admitted.Add(1)
	if f.err != nil {
		return nil, f.err
	}
	return func() { f.released.Add(1) }, nil
}

func newLimitedExecutor(t *testing.T, st *mockExecutorStore, httpClient *http.Client, mutate func(*ExecutorConfig)) *Executor {
	t.Helper()
	pool := NewPool(4)
	t.Cleanup(func() { _ = pool.Shutdown(context.Background()) })
	cfg := ExecutorConfig{
		Pool:              pool,
		Queue:             &mockExecQueue{},
		Store:             st,
		PollInterval:      time.Millisecond,
		HeartbeatInterval: time.Hour,
		HTTPClient:        httpClient,
		JWTSigningKey:     testRunTokenKey,
	}
	mutate(&cfg)
	return NewExecutor(cfg)
}

func TestExecutor_RunAdmission(t *testing.T) {
	t.Run("USE-066 a run whose limits cannot be checked is queued again and never called", func(t *testing.T) {
		var called atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			called.Add(1)
			w.WriteHeader(http.StatusOK)
		}))
		defer srv.Close()

		st := &mockExecutorStore{}
		// One attempt: a requeue that spent it would end the run.
		st.getJobFn = func(context.Context, string) (*domain.Job, error) { return testJob(srv.URL, 1, 5), nil }
		admission := &fakeRunAdmission{err: errors.New("read budgets: connection refused")}
		exec := newLimitedExecutor(t, st, srv.Client(), func(c *ExecutorConfig) {
			c.RunAdmission = admission
			// A deferred run is not a snooze, so no number of them ends it.
			c.MaxSnoozeCount = 1
		})
		run := testRun(1)
		run.Metadata = map[string]string{"snooze_count": "7"}
		before := time.Now()

		exec.execute(context.Background(), run)

		calls := st.statusUpdates()
		require.Len(t, calls, 1)
		assert.Equal(t, domain.RunStateRunning, calls[0].from)
		assert.Equal(t, domain.RunStateQueued, calls[0].to)
		retryAt, ok := calls[0].fields["next_retry_at"].(*time.Time)
		require.True(t, ok)
		assert.WithinDuration(t, before.Add(admissionRetryDelay), *retryAt, time.Second)
		assert.Equal(t, admissionDeferredReason, calls[0].fields["error"], "the database error is logged, not stored on the run")
		assert.NotContains(t, calls[0].fields, "attempt")
		assert.Equal(t, map[string]string{"admission_failures": "1", "admission_failed_generation": "0"}, calls[0].fields["metadata"])
		assert.Zero(t, called.Load())
		assert.Zero(t, admission.released.Load(), "a deferred run holds nothing to release")
	})

	for name, tc := range map[string]struct {
		failures, failedAt string
		wantFailures       string
		wantDelay          time.Duration
	}{
		"USE-066 the second failure in a row waits twice as long": {failures: "1", failedAt: "8", wantFailures: "2", wantDelay: 10 * time.Second},
		"USE-066 the sixth failure in a row waits 160 s":          {failures: "5", failedAt: "8", wantFailures: "6", wantDelay: 160 * time.Second},
		"USE-066 the wait stops at 5 minutes":                     {failures: "6", failedAt: "8", wantFailures: "7", wantDelay: 5 * time.Minute},
		"USE-066 a count past any real one stays at 5 minutes":    {failures: "9223372036854775807", failedAt: "8", wantFailures: "65", wantDelay: 5 * time.Minute},
		"USE-066 a claim that was checked in between starts over": {failures: "6", failedAt: "7", wantFailures: "1", wantDelay: 5 * time.Second},
		"USE-066 an unreadable count starts over":                 {failures: "many", failedAt: "8", wantFailures: "1", wantDelay: 5 * time.Second},
	} {
		t.Run(name, func(t *testing.T) {
			st := &mockExecutorStore{}
			st.getJobFn = func(context.Context, string) (*domain.Job, error) { return testJob("http://127.0.0.1:1", 1, 5), nil }
			exec := newLimitedExecutor(t, st, http.DefaultClient, func(c *ExecutorConfig) {
				c.RunAdmission = &fakeRunAdmission{err: errors.New("read budgets: connection refused")}
			})
			run := testRun(1)
			run.ClaimGeneration = 9
			run.Metadata = map[string]string{"admission_failures": tc.failures, "admission_failed_generation": tc.failedAt}
			before := time.Now()

			exec.execute(context.Background(), run)

			calls := st.statusUpdates()
			require.Len(t, calls, 1)
			retryAt, ok := calls[0].fields["next_retry_at"].(*time.Time)
			require.True(t, ok)
			assert.WithinDuration(t, before.Add(tc.wantDelay), *retryAt, time.Second)
			assert.Equal(t, map[string]string{"admission_failures": tc.wantFailures, "admission_failed_generation": "9"}, calls[0].fields["metadata"])
			assert.NotContains(t, calls[0].fields, "attempt")
		})
	}

	for name, tc := range map[string]struct {
		err      error
		statuses []domain.RunStateName
	}{
		"USE-059 a held run is left as admission left it":                      {err: fmt.Errorf("%w: budget", ErrRunHeld)},
		"RUNS-114 USE-057 a refused run ends non_retryable and is not retried": {err: fmt.Errorf("%w: budget", ErrRunRefused), statuses: []domain.RunStateName{domain.RunStateDeadLetter}},
	} {
		t.Run(name, func(t *testing.T) {
			var called atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				called.Add(1)
				w.WriteHeader(http.StatusOK)
			}))
			defer srv.Close()

			st := &mockExecutorStore{}
			st.getJobFn = func(context.Context, string) (*domain.Job, error) { return testJob(srv.URL, 3, 5), nil }
			exec := newLimitedExecutor(t, st, srv.Client(), func(c *ExecutorConfig) {
				c.RunAdmission = &fakeRunAdmission{err: tc.err}
			})

			exec.execute(context.Background(), testRun(1))

			updates := st.statusUpdates()
			require.Len(t, updates, len(tc.statuses))
			for i, call := range updates {
				assert.Equal(t, tc.statuses[i], call.to)
				assert.Equal(t, domain.FailureReasonNonRetryable, call.fields["failure_reason"])
			}
			assert.Zero(t, called.Load())
		})
	}

	t.Run("USE-055 an admitted run executes and its admission is released when the run ends", func(t *testing.T) {
		var called atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			called.Add(1)
			w.WriteHeader(http.StatusOK)
		}))
		defer srv.Close()

		st := &mockExecutorStore{}
		st.getJobFn = func(context.Context, string) (*domain.Job, error) { return testJob(srv.URL, 1, 5), nil }
		admission := &fakeRunAdmission{}
		exec := newLimitedExecutor(t, st, srv.Client(), func(c *ExecutorConfig) { c.RunAdmission = admission })

		exec.execute(context.Background(), testRun(1))

		assert.Equal(t, int32(1), called.Load())
		assert.Equal(t, int32(1), admission.admitted.Load())
		assert.Equal(t, int32(1), admission.released.Load())
	})

	t.Run("USE-055 with no admission configured the run executes", func(t *testing.T) {
		var called atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			called.Add(1)
			w.WriteHeader(http.StatusOK)
		}))
		defer srv.Close()

		st := &mockExecutorStore{}
		st.getJobFn = func(context.Context, string) (*domain.Job, error) { return testJob(srv.URL, 1, 5), nil }
		exec := newLimitedExecutor(t, st, srv.Client(), func(*ExecutorConfig) {})

		exec.execute(context.Background(), testRun(1))

		assert.Equal(t, int32(1), called.Load())
	})
}

type recordedRunCost struct {
	projectID, runID string
	workerMode       bool
}

type fakeRunCostRecorder struct {
	mu      sync.Mutex
	records []recordedRunCost
	err     error
	release chan struct{}
}

func (f *fakeRunCostRecorder) RecordRunCost(_ context.Context, projectID, runID string, workerMode bool) error {
	if f.release != nil {
		<-f.release
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.records = append(f.records, recordedRunCost{projectID, runID, workerMode})
	return f.err
}

func (f *fakeRunCostRecorder) snapshot() []recordedRunCost {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]recordedRunCost(nil), f.records...)
}

func TestExecutor_RunCostRecording(t *testing.T) {
	run := func() *domain.JobRun { return testRun(1) }

	t.Run("USE-014 a completed http run records one cost row at the http rate", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) }))
		defer srv.Close()
		st := &mockExecutorStore{}
		st.getJobFn = func(context.Context, string) (*domain.Job, error) {
			j := testJob(srv.URL, 1, 5)
			j.ProjectID = "proj-cost"
			return j, nil
		}
		rec := &fakeRunCostRecorder{}
		exec := newLimitedExecutor(t, st, srv.Client(), func(c *ExecutorConfig) { c.RunCostRecorder = rec })
		r := run()

		exec.execute(context.Background(), r)
		exec.costRecordWG.Wait()

		assert.Equal(t, []recordedRunCost{{projectID: "proj-cost", runID: r.ID, workerMode: false}}, rec.snapshot())
	})

	t.Run("USE-014 a run that ends failed with no attempts left is costed once", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusInternalServerError) }))
		defer srv.Close()
		st := &mockExecutorStore{}
		st.getJobFn = func(context.Context, string) (*domain.Job, error) { return testJob(srv.URL, 1, 5), nil }
		rec := &fakeRunCostRecorder{}
		exec := newLimitedExecutor(t, st, srv.Client(), func(c *ExecutorConfig) { c.RunCostRecorder = rec })

		exec.execute(context.Background(), run())
		exec.costRecordWG.Wait()

		assert.Len(t, rec.snapshot(), 1)
	})

	t.Run("USE-014 a worker mode run records at the worker rate", func(t *testing.T) {
		exec := newLimitedExecutor(t, &mockExecutorStore{}, http.DefaultClient, func(c *ExecutorConfig) {
			c.RunCostRecorder = &fakeRunCostRecorder{}
		})
		rec := exec.runCostRecorder.(*fakeRunCostRecorder)
		job := testJob("", 1, 5)
		job.ProjectID = "proj-w"
		job.ExecutionMode = domain.ExecutionModeWorker
		r := run()

		exec.recordWorkerModeCost(context.Background(), r, job)
		exec.costRecordWG.Wait()

		assert.Equal(t, []recordedRunCost{{projectID: "proj-w", runID: r.ID, workerMode: true}}, rec.snapshot())
	})

	t.Run("USE-014 a worker mode job is not costed on the http completion path", func(t *testing.T) {
		rec := &fakeRunCostRecorder{}
		exec := newLimitedExecutor(t, &mockExecutorStore{}, http.DefaultClient, func(c *ExecutorConfig) { c.RunCostRecorder = rec })
		job := testJob("", 1, 5)
		job.ExecutionMode = domain.ExecutionModeWorker

		exec.recordHTTPRunCost(context.Background(), job, run())
		exec.costRecordWG.Wait()

		assert.Empty(t, rec.snapshot())
	})

	t.Run("USE-013 a recorder failure is logged and does not fail the caller", func(t *testing.T) {
		rec := &fakeRunCostRecorder{err: errors.New("db down")}
		exec := newLimitedExecutor(t, &mockExecutorStore{}, http.DefaultClient, func(c *ExecutorConfig) { c.RunCostRecorder = rec })

		assert.NotPanics(t, func() {
			exec.recordTerminalRunCost(context.Background(), testJob("", 1, 5), run())
			exec.costRecordWG.Wait()
		})
		assert.Len(t, rec.snapshot(), 1)
	})

	t.Run("USE-014 no recorder, a nil job, or a nil run records nothing", func(t *testing.T) {
		exec := newLimitedExecutor(t, &mockExecutorStore{}, http.DefaultClient, func(*ExecutorConfig) {})
		assert.NotPanics(t, func() {
			exec.recordTerminalRunCost(context.Background(), testJob("", 1, 5), run())
		})

		rec := &fakeRunCostRecorder{}
		exec = newLimitedExecutor(t, &mockExecutorStore{}, http.DefaultClient, func(c *ExecutorConfig) { c.RunCostRecorder = rec })
		exec.recordTerminalRunCost(context.Background(), nil, run())
		exec.recordTerminalRunCost(context.Background(), testJob("", 1, 5), nil)
		exec.costRecordWG.Wait()
		assert.Empty(t, rec.snapshot())
	})

	t.Run("USE-013 the record outlives a canceled request context", func(t *testing.T) {
		rec := &fakeRunCostRecorder{}
		exec := newLimitedExecutor(t, &mockExecutorStore{}, http.DefaultClient, func(c *ExecutorConfig) { c.RunCostRecorder = rec })
		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		exec.recordTerminalRunCost(ctx, testJob("", 1, 5), run())
		exec.costRecordWG.Wait()

		assert.Len(t, rec.snapshot(), 1)
	})

	t.Run("USE-013 shutdown waits for an in-flight cost record", func(t *testing.T) {
		rec := &fakeRunCostRecorder{release: make(chan struct{})}
		exec := newLimitedExecutor(t, &mockExecutorStore{}, http.DefaultClient, func(c *ExecutorConfig) { c.RunCostRecorder = rec })
		exec.recordTerminalRunCost(context.Background(), testJob("", 1, 5), run())

		runCtx, cancelRun := context.WithCancel(context.Background())
		defer cancelRun()
		runDone := make(chan struct{})
		go func() {
			defer close(runDone)
			exec.Run(runCtx)
		}()
		require.Eventually(t, exec.runStarted.Load, 2*time.Second, time.Millisecond)

		done := make(chan error, 1)
		go func() { done <- exec.Shutdown(context.Background()) }()

		select {
		case err := <-done:
			require.Fail(t, "shutdown returned while a cost record was still in flight", "error: %v", err)
		case <-time.After(100 * time.Millisecond):
		}

		close(rec.release)
		select {
		case err := <-done:
			require.NoError(t, err)
		case <-time.After(5 * time.Second):
			require.Fail(t, "shutdown did not return after the cost record finished")
		}
		assert.Len(t, rec.snapshot(), 1)
		<-runDone
	})
}
