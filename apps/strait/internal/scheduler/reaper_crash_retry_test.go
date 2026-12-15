package scheduler

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

// reapOne runs a stale pass over one run of job and returns where it moved.
//
//nolint:gocritic // the helper takes its own copy of the run
func reapOne(t *testing.T, run domain.JobRun, job *domain.Job, callback PipelineCallback) (to domain.RunStateName, fields map[string]any) {
	t.Helper()
	store := &mockReaperStore{
		listStaleRunsFn: func(context.Context, time.Duration) ([]domain.JobRun, error) { return []domain.JobRun{run}, nil },
		getJobFn:        func(context.Context, string) (*domain.Job, error) { return job, nil },
		updateRunStatusFn: func(_ context.Context, id string, from, target domain.RunStateName, got map[string]any) error {
			require.Equal(t, run.ID, id, "the same run is retried, so its idempotency key is kept")
			require.Equal(t, domain.RunStateRunning, from)
			reason, _ := got["failure_reason"].(domain.FailureReason)
			_, err := domain.TransitionRun(from, target, reason)
			require.NoError(t, err)
			to, fields = target, got
			return nil
		},
	}
	NewReaper(store, time.Second, time.Minute, 0, 0, false, callback).reapStale(context.Background())
	return to, fields
}

func TestReaper_RetryStaleRunUsesBackoffAndKeepsPipelineCallbackSilent(t *testing.T) {
	t.Parallel()

	callbackCalled := false
	callback := &mockPipelineCallback{
		onJobRunTerminalFn: func(context.Context, *domain.JobRun) error {
			callbackCalled = true
			return nil
		},
	}
	run := domain.JobRun{ID: "run-1", JobID: "job-1", Status: domain.RunStateRunning, Attempt: 1}

	to, fields := reapOne(t, run, &domain.Job{MaxAttempts: 3}, callback)

	require.Equal(t, domain.RunStateQueued, to)
	require.NotContains(t, fields, "failure_reason")
	require.EqualValues(t, 2, fields["attempt"])
	retryAt, _ := fields["next_retry_at"].(time.Time)
	require.True(t, retryAt.After(time.Now()), "the requeue write carries the retry time")
	require.False(t, callbackCalled)
}

// A crashed attempt of a pipeline step waits as long as a failed one: by the retry settings of the step.
func TestReaper_RetryStaleRunOfAStepUsesTheStepsDelays(t *testing.T) {
	t.Parallel()
	reap := func(steps map[string]*domain.PipelineStep, stepsErr error) (fields map[string]any) {
		run := domain.JobRun{ID: "run-1", JobID: "job-1", PipelineStepRunID: "sr-1", Status: domain.RunStateRunning, Attempt: 1}
		store := &mockReaperStore{
			stepRetrySettings: steps, stepRetrySettingsErr: stepsErr,
			listStaleRunsFn: func(context.Context, time.Duration) ([]domain.JobRun, error) { return []domain.JobRun{run}, nil },
			getJobFn:        func(context.Context, string) (*domain.Job, error) { return &domain.Job{MaxAttempts: 3}, nil },
			updateRunStatusFn: func(_ context.Context, _ string, _, _ domain.RunStateName, got map[string]any) error {
				fields = got
				return nil
			},
		}
		NewReaper(store, time.Second, time.Minute, 0, 0, false, nil).reapStale(context.Background())
		return fields
	}

	t.Run("PIPE-099 the delay is the step's", func(t *testing.T) {
		t.Parallel()
		fields := reap(map[string]*domain.PipelineStep{"sr-1": {RetryBackoff: domain.RetryBackoffFixed, RetryInitialDelaySecs: 1000}}, nil)
		retryAt, ok := fields["next_retry_at"].(time.Time)
		require.True(t, ok)
		assert.InDelta(t, 1000, time.Until(retryAt).Seconds(), 205, "1000 seconds, spread by 20 percent")
	})

	t.Run("PIPE-099 a step that cannot be read leaves its run for the next pass", func(t *testing.T) {
		t.Parallel()
		assert.Nil(t, reap(nil, assert.AnError))
	})
}

func TestReaper_RetryStaleRunStopsWhenAttemptsExhausted(t *testing.T) {
	t.Parallel()

	run := domain.JobRun{ID: "run-1", JobID: "job-1", Status: domain.RunStateRunning, Attempt: 2}

	to, _ := reapOne(t, run, &domain.Job{MaxAttempts: 2}, nil)

	require.Equal(t, domain.RunStateDeadLetter, to)
}

func TestReaper_RetryStaleRunStopsWhenJobMissing(t *testing.T) {
	t.Parallel()

	run := domain.JobRun{ID: "run-1", JobID: "job-missing", Status: domain.RunStateRunning, Attempt: 1}

	to, _ := reapOne(t, run, nil, nil)

	require.Equal(t, domain.RunStateDeadLetter, to)
}

func TestReaper_LostHeartbeat(t *testing.T) {
	t.Parallel()

	reap := func(t *testing.T, attempt int) (to domain.RunStateName, fields map[string]any, ended []domain.JobRun) {
		t.Helper()
		callback := &mockPipelineCallback{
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

// The reaper spends the budget stored on the run, so editing the job does not change how many
// attempts a run already created may make.
func TestReaper_RetryStaleRunUsesTheRunsAttemptBudget(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		runBudget   int
		jobAttempts int
		want        domain.RunStateName
	}{
		{name: "RUNS-100 the run allows more than the job", runBudget: 5, jobAttempts: 3, want: domain.RunStateQueued},
		{name: "RUNS-100 the job was raised after the run was created", runBudget: 3, jobAttempts: 9, want: domain.RunStateDeadLetter},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			run := domain.JobRun{
				ID: "run-1", JobID: "job-1", Status: domain.RunStateRunning, Attempt: 3, MaxAttempts: tt.runBudget,
			}
			to, _ := reapOne(t, run, &domain.Job{MaxAttempts: tt.jobAttempts}, nil)
			assert.Equal(t, tt.want, to)
		})
	}
}
