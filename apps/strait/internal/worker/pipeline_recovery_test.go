//nolint:nilnil // test doubles answer "nothing there" with nil, nil
package worker

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	orcstore "strait/internal/store"
)

func TestExecutor_PipelineStepVisibilityRaceRequeues(t *testing.T) {
	t.Parallel()

	store := &mockExecutorStore{
		getJobFn: func(context.Context, string) (*domain.Job, error) {
			return testJob("https://example.com", 3, 30), nil
		},
		getPipelineStepRunFn: func(context.Context, string) (*domain.PipelineStepRun, error) {
			return nil, orcstore.ErrPipelineStepRunNotFound
		},
	}
	exec := newTestExecutor(t, store, &mockExecQueue{}, time.Hour, nil)
	run := testRun(1)
	run.PipelineStepRunID = "wsr-missing"

	exec.execute(context.Background(), run)

	calls := store.statusUpdates()
	require.Len(t, calls,
		1)
	require.Equal(t, domain.RunStateWaiting, calls[0].to)
	require.NotNil(t, calls[0].fields["next_retry_at"])
	require.NotContains(t, calls[0].fields, "attempt", "a deferral spends no attempt")
}

func TestResolveExecutionPolicy_WrapsMissingStepRunAsTransient(t *testing.T) {
	t.Parallel()

	store := &mockExecutorStore{
		getPipelineStepRunFn: func(context.Context, string) (*domain.PipelineStepRun, error) {
			return nil, nil
		},
	}
	exec := &Executor{store: store, logger: noopLogger()}
	run := &domain.JobRun{ProjectID: testProjectID, ID: "run-1", PipelineStepRunID: "wsr-missing"}

	_, err := exec.resolveExecutionPolicy(context.Background(), run, executionPolicy{maxAttempts: 3})
	require.ErrorIs(t,
		err, orcstore.
			ErrPipelineStepRunNotFound)
}
