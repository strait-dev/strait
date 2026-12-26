package worker

import (
	"context"
	"errors"
	"io"
	"runtime"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

// newSnoozeTestExecutor creates an Executor with the given maxSnoozeCount
// and event channel, suitable for testing snoozeRun.
func newSnoozeTestExecutor(t *testing.T, store *mockExecutorStore, maxSnoozeCount int) *Executor {
	t.Helper()

	pool := NewPool(4)
	t.Cleanup(func() { _ = pool.Shutdown(context.Background()) })

	exec := NewExecutor(ExecutorConfig{
		JWTSigningKey:  testRunTokenKey,
		Pool:           pool,
		Queue:          &mockExecQueue{},
		Store:          store,
		PollInterval:   time.Millisecond,
		MaxSnoozeCount: maxSnoozeCount,
	})
	return exec
}

func TestSnoozeTransitionState(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		metadata map[string]string
		want     int
	}{
		{name: "nil metadata", want: 1},
		{name: "empty metadata", metadata: map[string]string{}, want: 1},
		{name: "existing count", metadata: map[string]string{"snooze_count": "5"}, want: 6},
		{name: "malformed count", metadata: map[string]string{"snooze_count": "not-a-number"}, want: 1},
		{name: "negative count", metadata: map[string]string{"snooze_count": "-5"}, want: -4},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			run := testRun(1)
			run.Metadata = tt.metadata
			state := newSnoozeTransitionState(run, "reason")
			require.Equal(t,
				tt.want,
				state.count,
			)
		})
	}
}

// The names are the columns the store writes; one it does not know fails the write.
func TestUncalledRunColumns(t *testing.T) {
	t.Parallel()

	at := time.Now()
	state := snoozeTransitionState{count: 3}
	assert.Equal(t, map[string]any{
		"error": "endpoint health score below threshold", "started_at": nil, "finished_at": nil,
		"next_retry_at": &at, "next_retry_before_expiry": true, "metadata": map[string]string{"snooze_count": "3"},
	}, uncalledRun{
		reason: "endpoint health score below threshold", retryAt: at, metadata: state.metadata(), beforeExpiry: true,
	}.columns())
	assert.Equal(t, map[string]any{
		"error": "busy", "started_at": nil, "finished_at": nil, "next_retry_at": &at,
	}, uncalledRun{reason: "busy", retryAt: at}.columns(), "metadata that did not change is not written")
}

func TestSnoozeTransitionStateExceeds(t *testing.T) {
	t.Parallel()
	require.True(t,
		(snoozeTransitionState{count: 4}).exceeds(3))
	require.False(t,
		(snoozeTransitionState{count: 3}).exceeds(3))
	require.False(t,
		(snoozeTransitionState{count: 100}).exceeds(0))
}

// collectEvents subscribes a test subscriber that collects events into a slice.
// Returns a function that polls until at least one event arrives (or 2s timeout),
// then returns all collected events. Thread-safe.
func collectEvents(exec *Executor) func() []RunLifecycleEvent {
	var mu sync.Mutex
	var events []RunLifecycleEvent

	exec.Subscribe(func(_ context.Context, event RunLifecycleEvent) {
		mu.Lock()
		events = append(events, event)
		mu.Unlock()
	})
	go exec.runEventLoop()

	return func() []RunLifecycleEvent {
		deadline := time.After(2 * time.Second)
		ticker := time.NewTicker(time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				mu.Lock()
				n := len(events)
				mu.Unlock()
				if n > 0 {
					// Yield to let any in-flight concurrent emits land.
					runtime.Gosched()
					mu.Lock()
					out := make([]RunLifecycleEvent, len(events))
					copy(out, events)
					mu.Unlock()
					return out
				}
			case <-deadline:
				mu.Lock()
				out := make([]RunLifecycleEvent, len(events))
				copy(out, events)
				mu.Unlock()
				return out
			}
		}
	}
}

// snoozeRun tests.

func TestSnoozeRun_IncrementsSnoozeCount(t *testing.T) {
	t.Parallel()
	store := &mockExecutorStore{}
	exec := newSnoozeTestExecutor(t, store, 0)

	run := testRun(1)
	run.Status = domain.RunStateRunning
	exec.snoozeRun(context.Background(), run, "circuit breaker open", nil)

	calls := store.statusUpdates()
	require.Len(t, calls,
		1)

	c := calls[0]
	require.False(t,
		c.from !=
			domain.RunStateRunning ||
			c.to !=
				domain.
					RunStateWaiting)

	meta, ok := c.fields["metadata"].(map[string]string)
	require.True(t,
		ok)
	require.Equal(t,
		"1", meta["snooze_count"])
}

func TestSnoozeRun_IncrementsExistingSnoozeCount(t *testing.T) {
	t.Parallel()
	store := &mockExecutorStore{}
	exec := newSnoozeTestExecutor(t, store, 0)

	run := testRun(1)
	run.Status = domain.RunStateRunning
	run.Metadata = map[string]string{"snooze_count": "5"}
	exec.snoozeRun(context.Background(), run, "bulkhead full", nil)

	calls := store.statusUpdates()
	require.Len(t, calls,
		1)

	meta := calls[0].fields["metadata"].(map[string]string)
	require.Equal(t,
		"6", meta["snooze_count"])
}

func TestSnoozeRun_DoesNotIncrementAttempt(t *testing.T) {
	t.Parallel()
	store := &mockExecutorStore{}
	exec := newSnoozeTestExecutor(t, store, 0)

	run := testRun(3)
	run.Status = domain.RunStateRunning
	exec.snoozeRun(context.Background(), run, "circuit breaker open", nil)

	calls := store.statusUpdates()
	require.Len(t, calls,
		1)

	if _, hasAttempt := calls[0].fields["attempt"]; hasAttempt {
		require.Fail(t,

			"snooze should not set attempt field")
	}
}

func TestSnoozeRun_SetsRetryAt(t *testing.T) {
	t.Parallel()
	store := &mockExecutorStore{}
	exec := newSnoozeTestExecutor(t, store, 0)

	retryAt := time.Now().Add(30 * time.Second)
	run := testRun(1)
	run.Status = domain.RunStateRunning
	exec.snoozeRun(context.Background(), run, "health score low", &retryAt)

	require.Len(t, store.statusUpdates(), 1, "one write moves the run and sets its retry time")
	scheduled := store.scheduleRetries()
	require.Len(t, scheduled,

		1)
	require.True(t,
		scheduled[0].at.Equal(retryAt))
}

func TestSnoozeRun_SendsNoReadyEvent(t *testing.T) {
	t.Parallel()
	store := &mockExecutorStore{}
	exec := newSnoozeTestExecutor(t, store, 0)
	exec.queue = &mockExecQueue{
		enqueueExistingFn: func(context.Context, *domain.JobRun) error {
			require.Fail(t, "a snoozed run is queued by its wake, not by the executor")
			return nil
		},
	}

	run := testRun(1)
	run.Status = domain.RunStateRunning
	exec.snoozeRun(context.Background(), run, "circuit breaker open", nil)
}

//nolint:paralleltest,tparallel // the subtests share one fixture and run in order
func TestSnoozeRun_FieldsMap(t *testing.T) {
	t.Parallel()
	store := &mockExecutorStore{}
	exec := newSnoozeTestExecutor(t, store, 0)

	reason := "circuit breaker open for endpoint"
	run := testRun(1)
	run.Status = domain.RunStateRunning
	exec.snoozeRun(context.Background(), run, reason, nil)

	calls := store.statusUpdates()
	require.Len(t, calls,
		1)

	f := calls[0].fields

	t.Run("ClearsStartedAt", func(t *testing.T) {
		require.Nil(t, f["started_at"])
	})
	t.Run("ClearsFinishedAt", func(t *testing.T) {
		require.Nil(t, f["finished_at"])
	})
	t.Run("SetsNoFailureReason", func(t *testing.T) {
		require.NotContains(t, f, "failure_reason")
	})
	t.Run("SetsErrorReason", func(t *testing.T) {
		require.Equal(t,
			reason, f["error"])
	})
	t.Run("SetsAWakeTime", func(t *testing.T) {
		require.Len(t, store.scheduleRetries(), 1)
		require.WithinDuration(t, time.Now(), store.scheduleRetries()[0].at, time.Minute)
	})
}

func TestSnoozeRun_MaxSnoozeExceeded_SystemFails(t *testing.T) {
	t.Parallel()
	store := &mockExecutorStore{}
	exec := newSnoozeTestExecutor(t, store, 2) // max=2

	run := testRun(1)
	run.Status = domain.RunStateRunning
	run.Metadata = map[string]string{"snooze_count": "2"} // will increment to 3, exceeds 2

	exec.snoozeRun(context.Background(), run, "circuit breaker open", nil)

	calls := store.statusUpdates()
	require.NotEmpty(t, calls)

	// handleSystemFailure transitions from current status to SystemFailed
	last := calls[len(calls)-1]
	require.Equal(t,
		domain.RunStateDeadLetter,

		last.
			to)
}

func TestSnoozeRun_MaxSnoozeAtBoundary_StillSnoozes(t *testing.T) {
	t.Parallel()
	store := &mockExecutorStore{}
	exec := newSnoozeTestExecutor(t, store, 3) // max=3

	run := testRun(1)
	run.Status = domain.RunStateRunning
	run.Metadata = map[string]string{"snooze_count": "2"} // will increment to 3, equals max

	exec.snoozeRun(context.Background(), run, "circuit breaker open", nil)

	calls := store.statusUpdates()
	require.Len(t, calls,
		1)
	require.Equal(t,
		domain.RunStateWaiting,

		calls[0].to)
}

func TestSnoozeRun_MaxSnoozeZero_Disabled(t *testing.T) {
	t.Parallel()
	store := &mockExecutorStore{}
	exec := newSnoozeTestExecutor(t, store, 0) // 0 = disabled

	run := testRun(1)
	run.Status = domain.RunStateRunning
	run.Metadata = map[string]string{"snooze_count": "100"}

	exec.snoozeRun(context.Background(), run, "circuit breaker open", nil)

	calls := store.statusUpdates()
	require.Len(t, calls,
		1)
	require.Equal(t,
		domain.RunStateWaiting,

		calls[0].to)
}

func TestSnoozeRun_MalformedMetadata_TreatsAsZero(t *testing.T) {
	t.Parallel()
	store := &mockExecutorStore{}
	exec := newSnoozeTestExecutor(t, store, 0)

	run := testRun(1)
	run.Status = domain.RunStateRunning
	run.Metadata = map[string]string{"snooze_count": "not-a-number"}

	exec.snoozeRun(context.Background(), run, "circuit breaker open", nil)

	calls := store.statusUpdates()
	meta := calls[0].fields["metadata"].(map[string]string)
	require.Equal(t,
		"1", meta["snooze_count"])
}

func TestSnoozeRun_EmitsEventSnoozed(t *testing.T) {
	t.Parallel()
	store := &mockExecutorStore{}
	exec := newSnoozeTestExecutor(t, store, 0)
	getEvents := collectEvents(exec)
	t.Cleanup(func() { close(exec.eventCh) })

	run := testRun(2)
	run.Status = domain.RunStateRunning
	exec.snoozeRun(context.Background(), run, "bulkhead full", nil)

	events := getEvents()
	require.Len(t, events,
		1)

	ev := events[0]
	require.Equal(t,
		EventSnoozed,
		ev.Type,
	)
	require.Equal(t,
		domain.RunStateRunning,

		ev.FromStatus,
	)
	require.Equal(t,
		domain.RunStateWaiting,

		ev.ToStatus,
	)
	require.Equal(t, 2, ev.Attempt)
}

func TestSnoozeRun_UpdateStatusError_NoEmit(t *testing.T) {
	t.Parallel()
	store := &mockExecutorStore{
		updateRunStatusFn: func(_ context.Context, _ string, _, _ domain.RunStateName, _ map[string]any) error {
			return errForcedFailure
		},
	}
	exec := newSnoozeTestExecutor(t, store, 0)
	getEvents := collectEvents(exec)
	t.Cleanup(func() { close(exec.eventCh) })

	run := testRun(1)
	run.Status = domain.RunStateRunning
	exec.snoozeRun(context.Background(), run, "circuit breaker open", nil)

	events := getEvents()
	require.Empty(t, events)
}

// snoozeRun tests for a run whose attempt already started.

func TestSnoozeRunFromExecuting_TransitionsCorrectly(t *testing.T) {
	t.Parallel()
	store := &mockExecutorStore{}
	exec := newSnoozeTestExecutor(t, store, 0)

	run := testRun(1)
	run.Status = domain.RunStateRunning
	exec.snoozeRun(context.Background(), run, "container create timeout", nil)

	calls := store.statusUpdates()
	require.Len(t, calls,
		1)
	require.False(t,
		calls[0].
			from != domain.
			RunStateRunning ||
			calls[0].to != domain.RunStateWaiting,
	)
}

func TestSnoozeRunFromExecuting_IncrementsSnoozeCount(t *testing.T) {
	t.Parallel()
	store := &mockExecutorStore{}
	exec := newSnoozeTestExecutor(t, store, 0)

	run := testRun(1)
	run.Status = domain.RunStateRunning
	run.Metadata = map[string]string{"snooze_count": "3"}
	exec.snoozeRun(context.Background(), run, "container error", nil)

	calls := store.statusUpdates()
	meta := calls[0].fields["metadata"].(map[string]string)
	require.Equal(t,
		"4", meta["snooze_count"])
}

func TestSnoozeRunFromExecuting_MaxSnoozeExceeded(t *testing.T) {
	t.Parallel()
	store := &mockExecutorStore{}
	exec := newSnoozeTestExecutor(t, store, 2)

	run := testRun(1)
	run.Status = domain.RunStateRunning
	run.Metadata = map[string]string{"snooze_count": "2"}

	exec.snoozeRun(context.Background(), run, "container error", nil)

	calls := store.statusUpdates()
	require.NotEmpty(t, calls)

	last := calls[len(calls)-1]
	require.Equal(t,
		domain.RunStateDeadLetter,

		last.
			to)
}

func TestSnoozeRunFromExecuting_EmitsEventSnoozed(t *testing.T) {
	t.Parallel()
	store := &mockExecutorStore{}
	exec := newSnoozeTestExecutor(t, store, 0)
	getEvents := collectEvents(exec)
	t.Cleanup(func() { close(exec.eventCh) })

	run := testRun(1)
	run.Status = domain.RunStateRunning
	exec.snoozeRun(context.Background(), run, "container error", nil)

	events := getEvents()
	require.Len(t, events,
		1)

	ev := events[0]
	require.Equal(t,
		EventSnoozed,
		ev.Type,
	)
	require.Equal(t,
		domain.RunStateRunning,

		ev.FromStatus,
	)
	require.Equal(t,
		domain.RunStateWaiting,

		ev.ToStatus,
	)
}

// errForcedFailure is a sentinel error for tests that need store operations to fail.
var errForcedFailure = errors.New("forced test failure")

// A run that was not called and stays running is taken for lost and loses an attempt.
func TestARunThatWasNotCalledIsHandedBackAfterALostConnection(t *testing.T) {
	t.Parallel()
	for name, handBack := range map[string]func(*Executor, *domain.JobRun){
		"RUNS-473 a wait": func(e *Executor, run *domain.JobRun) {
			e.waitRun(context.Background(), run, "full", new(time.Now().Add(time.Minute)))
		},
		"RUNS-474 an admission that could not be checked": func(e *Executor, run *domain.JobRun) {
			e.deferRun(context.Background(), run, admissionDeferredReason)
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			tries := 0
			store := &mockExecutorStore{snoozeRunWithLockFn: func(context.Context, string, domain.RunStateName, domain.RunStateName, map[string]any) error {
				tries++
				if tries == 1 {
					return io.ErrUnexpectedEOF
				}
				return nil
			}}

			handBack(newTestExecutor(t, store, &mockExecQueue{}, time.Hour, nil), testRun(1))

			assert.Equal(t, 2, tries)
		})
	}

	t.Run("RUNS-475 a closed gate", func(t *testing.T) {
		t.Parallel()
		tries := 0
		queue := &mockExecQueue{parkFn: func() error {
			tries++
			if tries == 1 {
				return io.ErrUnexpectedEOF
			}
			return nil
		}}
		exec := newTestExecutor(t, &mockExecutorStore{}, queue, time.Hour, nil)

		exec.holdAtGate(context.Background(), testRun(1), "gate", "closed", new(time.Now().Add(time.Minute)))

		assert.Equal(t, 2, tries)
	})
}
