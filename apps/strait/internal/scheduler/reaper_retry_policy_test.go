package scheduler

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

func TestReaper_LostHeartbeatFollowsThePolicyOfTheJob(t *testing.T) {
	t.Parallel()

	now := time.Date(2030, 1, 2, 12, 0, 0, 0, time.UTC)
	reap := func(t *testing.T, policy domain.RetryPolicy, since time.Time, clockErr error) (to domain.RunStateName, fields map[string]any) {
		t.Helper()
		policy.JitterPct = new(0)
		run := domain.JobRun{ID: "run-1", JobID: "job-1", Status: domain.RunStateRunning, Attempt: 2, MaxAttempts: 9, RetryingSince: &since}
		store := &mockReaperStore{
			dbNow: now, dbErr: clockErr,
			listStaleRunsFn: func(context.Context, time.Duration) ([]domain.JobRun, error) { return []domain.JobRun{run}, nil },
			getJobFn: func(context.Context, string) (*domain.Job, error) {
				return &domain.Job{MaxAttempts: 9, RetryPolicy: &policy}, nil
			},
			updateRunStatusFn: func(_ context.Context, _ string, _, target domain.RunStateName, got map[string]any) error {
				to, fields = target, got
				return nil
			},
		}
		NewReaper(store, time.Second, time.Minute, 0, 0, false, nil).reapStale(context.Background())
		return to, fields
	}

	t.Run("RUNS-107 a lost attempt past the limit ends with attempts left", func(t *testing.T) {
		t.Parallel()
		to, fields := reap(t, domain.RetryPolicy{GiveUpAfterSecs: 60}, now.Add(-time.Minute), nil)
		require.Equal(t, domain.RunStateDeadLetter, to)
		assert.Equal(t, domain.FailureReasonCrash, fields["failure_reason"])
		assert.Contains(t, fields["error"], "gave up")
	})

	t.Run("RUNS-107 a lost attempt inside the limit is retried and keeps the first start", func(t *testing.T) {
		t.Parallel()
		since := now.Add(-10 * time.Second)
		to, fields := reap(t, domain.RetryPolicy{GiveUpAfterSecs: 60}, since, nil)
		require.Equal(t, domain.RunStateQueued, to)
		assert.Equal(t, since, fields["retrying_since"])
	})

	t.Run("RUNS-106 a lost attempt outside the window waits for it", func(t *testing.T) {
		t.Parallel()
		to, fields := reap(t, domain.RetryPolicy{WindowCron: "* 14 * * *"}, now, nil)
		require.Equal(t, domain.RunStateQueued, to)
		retryAt, _ := fields["next_retry_at"].(time.Time)
		// The store takes the delay out of a time of this process.
		assert.WithinDuration(t, time.Now().Add(2*time.Hour), retryAt, 10*time.Second)
	})

	t.Run("RUNS-107 a run whose limit cannot be judged waits for the next pass", func(t *testing.T) {
		t.Parallel()
		to, _ := reap(t, domain.RetryPolicy{GiveUpAfterSecs: 60}, now, errors.New("db down"))
		assert.Empty(t, to)
	})
}
