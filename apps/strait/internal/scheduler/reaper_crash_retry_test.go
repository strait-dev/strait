package scheduler

import (
	"context"
	"testing"
	"time"

	"strait/internal/domain"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestReaper_RetryStaleRunUsesBackoffAndKeepsWorkflowCallbackSilent(t *testing.T) {
	t.Parallel()

	var queuedAttempt any
	var retryAt time.Time
	var transitionedTo domain.RunStateName
	callbackCalled := false
	callback := &mockWorkflowCallback{
		onJobRunTerminalFn: func(context.Context, *domain.JobRun) error {
			callbackCalled = true
			return nil
		},
	}
	store := &mockReaperStore{
		getJobFn: func(context.Context, string) (*domain.Job, error) {
			return &domain.Job{MaxAttempts: 3}, nil
		},
		updateRunStatusFn: func(_ context.Context, runID string, from, to domain.RunStateName, fields map[string]any) error {
			require.Equal(t, "run-1", runID)
			require.Equal(t, domain.RunStateRunning, from)
			require.NotContains(t, fields, "failure_reason")

			transitionedTo = to
			queuedAttempt = fields["attempt"]
			retryAt, _ = fields["next_retry_at"].(time.Time)
			return nil
		},
	}
	reaper := NewReaper(store, time.Second, time.Minute, 0, 0, false, callback)
	run := &domain.JobRun{ID: "run-1", JobID: "job-1", Status: domain.RunStateRunning, Attempt: 1}

	require.Equal(t, staleRetryRequeued, reaper.retryStaleRun(context.Background(), run))
	require.EqualValues(t, 2, queuedAttempt)
	require.True(t, retryAt.After(time.Now()), "the requeue write carries the retry time")
	require.Equal(t, domain.RunStateQueued, transitionedTo)
	require.False(t, callbackCalled)
}

func TestReaper_RetryStaleRunStopsWhenAttemptsExhausted(t *testing.T) {
	t.Parallel()

	store := &mockReaperStore{
		getJobFn: func(context.Context, string) (*domain.Job, error) {
			return &domain.Job{MaxAttempts: 2}, nil
		},
		updateRunStatusFn: func(context.Context, string, domain.RunStateName, domain.RunStateName, map[string]any) error {
			require.Fail(t, "the retry decision must not write when it cannot retry")
			return nil
		},
	}
	reaper := NewReaper(store, time.Second, time.Minute, 0, 0, false, nil)
	run := &domain.JobRun{ID: "run-1", JobID: "job-1", Status: domain.RunStateRunning, Attempt: 2}
	require.Equal(t, staleRetryExhausted, reaper.
		retryStaleRun(
			context.
				Background(), run))
}

func TestReaper_RetryStaleRunStopsWhenJobMissing(t *testing.T) {
	t.Parallel()

	store := &mockReaperStore{
		getJobFn: func(context.Context, string) (*domain.Job, error) {
			return nil, nil
		},
		updateRunStatusFn: func(context.Context, string, domain.RunStateName, domain.RunStateName, map[string]any) error {
			require.Fail(t, "the retry decision must not write when it cannot retry")
			return nil
		},
	}
	reaper := NewReaper(store, time.Second, time.Minute, 0, 0, false, nil)
	run := &domain.JobRun{ID: "run-1", JobID: "job-missing", Status: domain.RunStateRunning, Attempt: 1}

	require.Equal(t, staleRetryExhausted, reaper.retryStaleRun(context.Background(), run))
}

func TestReaper_LostHeartbeat(t *testing.T) {
	t.Parallel()

	reap := func(t *testing.T, attempt int) (to domain.RunStateName, fields map[string]any, ended []domain.JobRun) {
		t.Helper()
		callback := &mockWorkflowCallback{
			onJobRunTerminalFn: func(_ context.Context, run *domain.JobRun) error {
				ended = append(ended, *run)
				return nil
			},
		}
		store := &mockReaperStore{
			listStaleRunsFn: func(context.Context, time.Duration) ([]domain.JobRun, error) {
				return []domain.JobRun{{ID: "run-1", JobID: "job-1", Status: domain.RunStateRunning, Attempt: attempt}}, nil
			},
			getJobFn: func(context.Context, string) (*domain.Job, error) {
				return &domain.Job{MaxAttempts: 2}, nil
			},
			updateRunStatusFn: func(_ context.Context, id string, from, target domain.RunStateName, got map[string]any) error {
				require.Equal(t, "run-1", id, "the same run is retried, so its idempotency key is kept")
				reason, _ := got["failure_reason"].(domain.FailureReason)
				_, err := domain.TransitionRun(from, target, reason)
				require.NoError(t, err)
				to, fields = target, got
				return nil
			},
		}
		NewReaper(store, time.Second, time.Minute, 0, 0, false, callback).reapStale(context.Background())
		return to, fields, ended
	}

	t.Run("RUNS-140 a lost attempt with attempts left is queued again as the next attempt", func(t *testing.T) {
		t.Parallel()
		to, fields, ended := reap(t, 1)

		assert.Equal(t, domain.RunStateQueued, to)
		assert.EqualValues(t, 2, fields["attempt"])
		assert.NotContains(t, fields, "failure_reason")
		assert.Empty(t, ended)
	})

	t.Run("RUNS-140 a lost last attempt ends dead_letter with reason crash", func(t *testing.T) {
		t.Parallel()
		to, fields, ended := reap(t, 2)

		assert.Equal(t, domain.RunStateDeadLetter, to)
		assert.Equal(t, domain.FailureReasonCrash, fields["failure_reason"])
		require.Len(t, ended, 1)
		assert.Equal(t, domain.RunStateDeadLetter, ended[0].Status)
		assert.Equal(t, domain.FailureReasonCrash, ended[0].FailureReason)
	})
}

func FuzzNextStaleRunRetryAt(f *testing.F) {
	for _, seed := range []int{-10, 0, 1, 2, 8, 64} {
		f.Add(seed)
	}

	f.Fuzz(func(t *testing.T, attempt int) {
		before := time.Now()
		got := nextStaleRunRetryAt(attempt)
		require.False(t, got.
			Before(before))
		require.False(t, got.
			After(before.
				Add(
					time.
						Hour+time.Second)))
	})
}

func BenchmarkNextStaleRunRetryAt(b *testing.B) {
	b.ReportAllocs()
	for b.Loop() {
		_ = nextStaleRunRetryAt(3)
	}
}

// The reaper spends the budget stored on the run, so editing the job does not change how many
// attempts a run already created may make.
func TestReaper_RetryStaleRunUsesTheRunsAttemptBudget(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		runBudget   int
		jobAttempts int
		want        staleRetryOutcome
	}{
		{name: "RUNS-100 the run allows more than the job", runBudget: 5, jobAttempts: 3, want: staleRetryRequeued},
		{name: "RUNS-100 the job was raised after the run was created", runBudget: 3, jobAttempts: 9, want: staleRetryExhausted},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			store := &mockReaperStore{
				getJobFn: func(context.Context, string) (*domain.Job, error) {
					return &domain.Job{MaxAttempts: tt.jobAttempts}, nil
				},
				updateRunStatusFn: func(context.Context, string, domain.RunStateName, domain.RunStateName, map[string]any) error {
					return nil
				},
			}
			reaper := NewReaper(store, time.Second, time.Minute, 0, 0, false, nil)
			run := &domain.JobRun{
				ID: "run-1", JobID: "job-1", Status: domain.RunStateRunning, Attempt: 3, MaxAttempts: tt.runBudget,
			}
			assert.Equal(t, tt.want, reaper.retryStaleRun(context.Background(), run))
		})
	}
}
