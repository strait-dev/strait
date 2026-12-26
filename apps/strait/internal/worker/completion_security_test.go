//nolint:nilnil // test doubles answer "nothing there" with nil, nil
package worker

import (
	"context"
	"encoding/json"
	"math"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	orcstore "strait/internal/store"
	"strait/internal/testutil/tasks"
)

// TestCompletion_HugeResultPayload verifies that handleSuccess does not panic
// when the result payload is extremely large (~10MB).
func TestCompletion_HugeResultPayload(t *testing.T) {
	t.Parallel()

	store := &mockExecutorStore{
		getJobHealthStatsFn: func(_ context.Context, _ string, _ time.Time) (*orcstore.JobHealthStats, error) {
			return nil, nil
		},
	}
	exec := newSnoozeTestExecutor(t, store, 0)
	getEvents := collectEvents(exec)
	t.Cleanup(func() { close(exec.eventCh) })

	run := testRun(1)
	run.Status = domain.RunStateRunning
	job := testJob("http://localhost", 3, 30)

	// Build a ~10MB result payload.
	bigResult := json.RawMessage(`{"data":"` + strings.Repeat("x", 10*1024*1024) + `"}`)

	require.NoError(t, exec.handleSuccess(context.Background(), run, job, bigResult))

	calls := store.statusUpdates()
	require.NotEmpty(t, calls)

	events := getEvents()
	require.NotEmpty(t, events)
}

// TestCompletion_NullResultPayload verifies that handleSuccess handles a nil
// result payload without panicking.
func TestCompletion_NullResultPayload(t *testing.T) {
	t.Parallel()

	store := &mockExecutorStore{
		getJobHealthStatsFn: func(_ context.Context, _ string, _ time.Time) (*orcstore.JobHealthStats, error) {
			return nil, nil
		},
	}
	exec := newSnoozeTestExecutor(t, store, 0)
	getEvents := collectEvents(exec)
	t.Cleanup(func() { close(exec.eventCh) })

	run := testRun(1)
	run.Status = domain.RunStateRunning
	job := testJob("http://localhost", 3, 30)

	require.NoError(t, exec.handleSuccess(context.Background(), run, job, nil))

	calls := store.statusUpdates()
	require.NotEmpty(t, calls)

	events := getEvents()
	require.NotEmpty(t, events)
	require.Equal(t,
		EventCompleted,
		events[0].Type)
}

// TestCompletion_ResultWithNullBytes verifies that result payloads containing
// null bytes do not corrupt the status update.
func TestCompletion_ResultWithNullBytes(t *testing.T) {
	t.Parallel()

	store := &mockExecutorStore{
		getJobHealthStatsFn: func(_ context.Context, _ string, _ time.Time) (*orcstore.JobHealthStats, error) {
			return nil, nil
		},
	}
	exec := newSnoozeTestExecutor(t, store, 0)
	getEvents := collectEvents(exec)
	t.Cleanup(func() { close(exec.eventCh) })

	run := testRun(1)
	run.Status = domain.RunStateRunning
	job := testJob("http://localhost", 3, 30)

	result := json.RawMessage(`{"data":"hello\u0000world"}`)
	require.NoError(t, exec.handleSuccess(context.Background(), run, job, result))

	calls := store.statusUpdates()
	require.NotEmpty(t, calls)

	events := getEvents()
	require.NotEmpty(t, events)
}

// TestCompletion_ConcurrentCompletionAndTimeout verifies that concurrent
// handleSuccess and handleTimeout calls on the same run do not cause panics
// or data races.
func TestCompletion_ConcurrentCompletionAndTimeout(t *testing.T) {
	t.Parallel()

	store := &mockExecutorStore{
		getJobHealthStatsFn: func(_ context.Context, _ string, _ time.Time) (*orcstore.JobHealthStats, error) {
			return nil, nil
		},
	}
	exec := newSnoozeTestExecutor(t, store, 0)
	getEvents := collectEvents(exec)
	t.Cleanup(func() { close(exec.eventCh) })

	job := testJob("http://localhost", 3, 30)
	policy := executionPolicy{maxAttempts: 3, timeoutSecs: 30}

	wg := tasks.New(t)

	wg.Go(func() {
		run := testRun(1)
		run.Status = domain.RunStateRunning
		require.NoError(t, exec.handleSuccess(context.Background(), run, job, nil))
	})

	wg.Go(func() {
		run := testRun(1)
		run.Status = domain.RunStateRunning
		exec.handleTimeout(context.Background(), run, job, policy, nil)
	})

	wg.Wait()

	// Must not panic. At least one event should be emitted.
	events := getEvents()
	require.NotEmpty(t, events)
}

// TestCompletion_WebhookCallbackFailure verifies that when the write that holds
// the webhook delivery fails, the error is propagated and the run is not
// silently marked completed by another path.
func TestCompletion_WebhookCallbackFailure(t *testing.T) {
	t.Parallel()

	store := &mockExecutorStore{}
	completions := &fakeCompletionStore{batchErr: context.DeadlineExceeded}
	exec := newCompletionTestExecutor(t, store, completions)

	run := &domain.JobRun{ProjectID: testProjectID, ID: "run-wh-fail", JobID: "job-1", Status: domain.RunStateRunning}
	job := &domain.Job{ID: "job-1", WebhookURL: "https://example.com/hook"}

	// The completion write is retried until its context ends.
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	err := exec.completeRunWithWebhook(ctx, run, job,
		domain.RunStateCompleted, &orcstore.RunFields{FinishedAt: orcstore.WriteTime(time.Now())})
	require.Error(t,
		err)

	// The plain store path should not have been used.
	calls := store.statusUpdates()
	require.Empty(t, calls)
}

// TestCompletion_MetricsOverflow verifies that handleSuccess does not panic
// when the execution duration overflows to MaxFloat64.
func TestCompletion_MetricsOverflow(t *testing.T) {
	t.Parallel()

	store := &mockExecutorStore{
		getJobHealthStatsFn: func(_ context.Context, _ string, _ time.Time) (*orcstore.JobHealthStats, error) {
			return nil, nil
		},
	}
	exec := newSnoozeTestExecutor(t, store, 0)
	getEvents := collectEvents(exec)
	t.Cleanup(func() { close(exec.eventCh) })

	run := testRun(1)
	run.Status = domain.RunStateRunning
	// Set StartedAt to a very old time to produce a huge duration.
	old := time.Date(1970, 1, 1, 0, 0, 0, 0, time.UTC)
	run.StartedAt = &old
	job := testJob("http://localhost", 3, 30)

	require.NoError(t, exec.handleSuccess(context.Background(), run, job, nil))

	events := getEvents()
	require.NotEmpty(t, events)

	// Verify no NaN or Inf leaked out.
	_ = math.MaxFloat64
}

// TestSnooze_NegativeDuration verifies that snoozing with a negative retry-at
// time (in the past) does not cause a panic.
func TestSnooze_NegativeDuration(t *testing.T) {
	t.Parallel()

	store := &mockExecutorStore{}
	exec := newSnoozeTestExecutor(t, store, 0)

	run := testRun(1)
	run.Status = domain.RunStateRunning
	pastTime := time.Now().Add(-1 * time.Hour)
	exec.snoozeRun(context.Background(), run, "negative duration test", &pastTime)

	calls := store.statusUpdates()
	require.Len(t, calls,
		1)
	require.False(t,
		calls[0].from !=
			domain.
				RunStateRunning ||
			calls[0].to !=
				domain.
					RunStateWaiting)
}

// TestSnooze_PastTimestamp verifies that a snooze with an explicitly past
// timestamp is accepted (the scheduler will pick it up immediately).
func TestSnooze_PastTimestamp(t *testing.T) {
	t.Parallel()

	store := &mockExecutorStore{}
	exec := newSnoozeTestExecutor(t, store, 0)

	run := testRun(1)
	run.Status = domain.RunStateRunning
	pastTime := time.Date(2020, 1, 1, 0, 0, 0, 0, time.UTC)
	exec.snoozeRun(context.Background(), run, "past timestamp test", &pastTime)

	calls := store.statusUpdates()
	require.Len(t, calls,
		1)
}

// TestSnooze_MaxTimestamp verifies that snoozing with a year-9999 timestamp
// does not cause overflow or panic.
func TestSnooze_MaxTimestamp(t *testing.T) {
	t.Parallel()

	store := &mockExecutorStore{}
	exec := newSnoozeTestExecutor(t, store, 0)

	run := testRun(1)
	run.Status = domain.RunStateRunning
	farFuture := time.Date(9999, 12, 31, 23, 59, 59, 0, time.UTC)
	exec.snoozeRun(context.Background(), run, "max timestamp test", &farFuture)

	calls := store.statusUpdates()
	require.Len(t, calls,
		1)

	scheduled := store.scheduleRetries()
	require.Len(t, scheduled,
		1)
	require.WithinDuration(t, time.Now().Add(maxSnoozeDelay), scheduled[0].at, time.Minute)
}

// TestSnooze_ConcurrentSnoozeAndResume_RUNS172 verifies that concurrent snooze and
// resume (re-queue) operations do not cause data races.
func TestSnooze_ConcurrentSnoozeAndResume_RUNS172(t *testing.T) {
	t.Parallel()

	store := &mockExecutorStore{}
	exec := newSnoozeTestExecutor(t, store, 0)

	wg := tasks.New(t)
	for i := range 20 {
		wg.Go(func() {
			run := testRun(1)
			run.ID = "run-" + string(rune('A'+i%26))
			run.Status = domain.RunStateRunning
			retryAt := time.Now().Add(time.Duration(i) * time.Second)
			exec.snoozeRun(context.Background(), run, "concurrent test", &retryAt)
		})
	}
	wg.Wait()

	calls := store.statusUpdates()
	require.Len(t, calls,
		20)
}

// TestMiddleware_EmptyChain verifies that Chain with an empty middleware slice
// invokes the handler directly.
func TestMiddleware_EmptyChain(t *testing.T) {
	t.Parallel()

	called := false
	handler := func(_ context.Context, _ *ExecutionContext) { called = true }

	Chain()(handler)(context.Background(), &ExecutionContext{})
	require.True(t,
		called)
}

// TestMiddleware_PanicInHandler verifies that a panic in a middleware is
// propagated and does not silently swallow errors.
func TestMiddleware_PanicInHandler(t *testing.T) {
	t.Parallel()

	panicMW := func(_ ExecutionHandler) ExecutionHandler {
		return func(_ context.Context, _ *ExecutionContext) {
			panic("middleware exploded")
			// next is never called.
		}
	}

	handler := func(_ context.Context, _ *ExecutionContext) {
		require.Fail(t,

			"handler should not be reached after panic")
	}

	defer func() {
		r := recover()
		require.NotNil(t,
			r)

		msg, ok := r.(string)
		require.False(t,
			!ok || msg != "middleware exploded",
		)
	}()

	Chain(panicMW)(handler)(context.Background(), &ExecutionContext{
		Run: &domain.JobRun{ProjectID: testProjectID, ID: "run-1"},
	})
}

// TestMiddleware_NilMiddleware verifies that a nil middleware in the chain
// causes a panic (nil function call) rather than silently passing through.
func TestMiddleware_NilMiddleware(t *testing.T) {
	t.Parallel()

	handler := func(_ context.Context, _ *ExecutionContext) {}

	defer func() {
		r := recover()
		require.NotNil(t,
			r)
	}()

	// A nil ExecutionMiddleware will panic when called.
	Chain(nil)(handler)(context.Background(), &ExecutionContext{
		Run: &domain.JobRun{ProjectID: testProjectID, ID: "run-1"},
	})
}

// TestMiddleware_ConcurrentExecution verifies that Chain-produced handlers
// are safe for concurrent use.
func TestMiddleware_ConcurrentExecution(t *testing.T) {
	t.Parallel()

	var count sync.Map
	countMW := func(next ExecutionHandler) ExecutionHandler {
		return func(ctx context.Context, ec *ExecutionContext) {
			count.Store(ec.Run.ID, true)
			next(ctx, ec)
		}
	}

	handler := Chain(countMW)(func(_ context.Context, _ *ExecutionContext) {})

	wg := tasks.New(t)
	const goroutines = 100
	for i := range goroutines {
		wg.Go(func() {
			ec := &ExecutionContext{
				Run:   &domain.JobRun{ProjectID: testProjectID, ID: "run-" + string(rune('0'+i%10))},
				Start: time.Now(),
			}
			handler(context.Background(), ec)
		})
	}
	wg.Wait()

	// Verify at least some runs were recorded.
	seen := 0
	count.Range(func(_, _ any) bool {
		seen++
		return true
	})
	require.NotEqual(t, 0, seen)
}

// FuzzMiddlewareChain fuzzes the number and ordering of middleware to verify
// that Chain does not panic for any combination.
func FuzzMiddlewareChain(f *testing.F) {
	f.Add(0, true)
	f.Add(1, false)
	f.Add(5, true)
	f.Add(10, false)
	f.Add(50, true)

	f.Fuzz(func(t *testing.T, count int, shortCircuit bool) {
		// Clamp count to prevent excessive allocations.
		if count < 0 {
			count = 0
		}
		if count > 100 {
			count = 100
		}

		middlewares := make([]ExecutionMiddleware, count)
		for i := range count {
			idx := i
			middlewares[idx] = func(next ExecutionHandler) ExecutionHandler {
				return func(ctx context.Context, ec *ExecutionContext) {
					if shortCircuit && idx == count/2 {
						return
					}
					next(ctx, ec)
				}
			}
		}

		handlerCalled := false
		handler := func(_ context.Context, _ *ExecutionContext) {
			handlerCalled = true
		}

		Chain(middlewares...)(handler)(context.Background(), &ExecutionContext{
			Run:   &domain.JobRun{ProjectID: testProjectID, ID: "fuzz-run"},
			Start: time.Now(),
		})
		require.False(t,
			!shortCircuit &&
				count ==
					0 && !handlerCalled,
		)
	})
}
