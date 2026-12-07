package worker

import (
	"context"
	"testing"
	"time"

	"strait/internal/dispatch"
	"strait/internal/domain"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestRunAttemptBudget(t *testing.T) {
	t.Parallel()

	t.Run("RUNS-100 a run with max_attempts 5 on a job with 3 retries after attempt 3 and ends at 5", func(t *testing.T) {
		t.Parallel()
		store := &mockExecutorStore{}
		exec := newSnoozeTestExecutor(t, store, 0)
		job := testJob("http://localhost", 3, 30)
		run := testRun(3)
		run.MaxAttempts = 5

		policy := defaultExecutionPolicy(job).forRun(run)
		exec.handleFailure(context.Background(), run, job, policy, serverError(), nil)
		queued := requireStatusUpdateTo(t, store.statusUpdates(), domain.RunStateQueued)
		assert.EqualValues(t, 4, queued.fields["attempt"])

		run.Attempt = 5
		exec.handleFailure(context.Background(), run, job, policy, serverError(), nil)
		requireLastStatusUpdateTo(t, store.statusUpdates(), domain.RunStateDeadLetter)
	})

	t.Run("RUNS-100 raising the job's max_attempts does not extend a run already created", func(t *testing.T) {
		t.Parallel()
		run := testRun(1)
		run.MaxAttempts = 3

		require.Equal(t, 3, defaultExecutionPolicy(testJob("http://localhost", 10, 30)).forRun(run).maxAttempts)
	})
}

func TestRetryPolicyDrivesTheExecutor(t *testing.T) {
	t.Parallel()

	failOnce := func(t *testing.T, job *domain.Job, err error) (*mockExecutorStore, time.Time) {
		t.Helper()
		store := &mockExecutorStore{}
		exec := newSnoozeTestExecutor(t, store, 0)
		run := testRun(1)
		before := time.Now()
		exec.handleFailure(context.Background(), run, job, defaultExecutionPolicy(job).forRun(run), err, nil)
		return store, before
	}

	t.Run("RUNS-109 a retry delay above an hour leaves the run queued with a stored wake time", func(t *testing.T) {
		t.Parallel()
		job := testJob("http://localhost", 3, 30)
		job.RetryPolicy = &domain.RetryPolicy{
			Backoff: domain.RetryBackoffCustom, DelaysSecs: []int{7200}, JitterPct: new(0),
		}

		store, before := failOnce(t, job, serverError())

		requireStatusUpdateTo(t, store.statusUpdates(), domain.RunStateQueued)
		scheduled := store.scheduleRetries()
		require.Len(t, scheduled, 1)
		assert.WithinDuration(t, before.Add(2*time.Hour), scheduled[0].at, 5*time.Second)
	})

	t.Run("retry_on without the reason ends the run at once", func(t *testing.T) {
		t.Parallel()
		job := testJob("http://localhost", 3, 30)
		job.RetryPolicy = &domain.RetryPolicy{RetryOn: []domain.FailureReason{domain.FailureReasonUnreachable}}

		store, _ := failOnce(t, job, serverError())

		requireStatusUpdateTo(t, store.statusUpdates(), domain.RunStateDeadLetter)
		assert.Empty(t, store.scheduleRetries())
	})
}

func TestRetryKeepsTheIdempotencyKey(t *testing.T) {
	t.Parallel()
	exec := &Executor{jwtSigningKey: targetTestJWTKey}
	job := testJob("https://example.com", 5, 30)

	t.Run("RUNS-121 every attempt of a run sends the same key", func(t *testing.T) {
		t.Parallel()
		var keys []string
		for attempt := 1; attempt <= 3; attempt++ {
			headers, err := sentCallHeaders(exec, job, testRun(attempt))
			require.NoError(t, err)
			keys = append(keys, headers.Get(dispatch.HeaderIdempotencyKey))
		}
		assert.NotEmpty(t, keys[0])
		assert.Equal(t, []string{keys[0], keys[0], keys[0]}, keys)
	})
}
