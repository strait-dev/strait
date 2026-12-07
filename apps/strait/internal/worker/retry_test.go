package worker

import (
	"context"
	"testing"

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
