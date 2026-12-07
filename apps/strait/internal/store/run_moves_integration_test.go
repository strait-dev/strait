//go:build integration

package store_test

import (
	"context"
	"testing"
	"time"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// claimedRun returns a running run and the context of the worker that claimed it.
func claimedRun(t *testing.T, ctx context.Context, q *store.Queries, projectID string) (*domain.JobRun, context.Context) {
	t.Helper()
	run := executingRun(t, ctx, q, projectID)
	var generation int64
	require.NoError(t, testDB.Pool.QueryRow(ctx,
		`SELECT ready_generation FROM runs WHERE id = $1`, run.ID).Scan(&generation))
	return run, store.WithRunClaim(ctx, run.ID, generation)
}

func TestRunClaimIsReleasedByPauseAndWait(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)

	retry := func(claim context.Context, id string) error {
		return q.UpdateRunStatus(claim, id, domain.RunStateRunning, domain.RunStateQueued,
			map[string]any{"attempt": 2})
	}

	t.Run("R6 a claim holder cannot report its retry after a pause and a resume", func(t *testing.T) {
		mustClean(t, ctx)
		run, claim := claimedRun(t, ctx, q, testutil.ID("project-r6-resume"))
		require.NoError(t, q.UpdateRunStatus(ctx, run.ID, domain.RunStateRunning, domain.RunStatePaused, nil))
		require.NoError(t, q.UpdateRunStatus(ctx, run.ID, domain.RunStatePaused, domain.RunStateQueued, nil))

		require.ErrorIs(t, retry(claim, run.ID), store.ErrRunConflict)

		got, err := q.GetRun(ctx, run.ID)
		require.NoError(t, err)
		assert.Equal(t, domain.RunStateQueued, got.Status)
		assert.Equal(t, 1, got.Attempt)
	})

	t.Run("R6 a claim holder cannot report its retry after a restart", func(t *testing.T) {
		mustClean(t, ctx)
		run, claim := claimedRun(t, ctx, q, testutil.ID("project-r6-restart"))
		require.NoError(t, q.UpdateRunStatus(ctx, run.ID, domain.RunStateRunning, domain.RunStateQueued, nil))

		require.ErrorIs(t, retry(claim, run.ID), store.ErrRunConflict)
	})

	t.Run("a claim holder may repeat the retry it wrote", func(t *testing.T) {
		mustClean(t, ctx)
		run, claim := claimedRun(t, ctx, q, testutil.ID("project-claim-repeat"))
		require.NoError(t, retry(claim, run.ID))
		require.NoError(t, retry(claim, run.ID))
	})
}

func TestPausedRunsAreUnfinished(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)

	pausedRun := func(t *testing.T, project string) (*domain.Job, *domain.JobRun) {
		t.Helper()
		mustClean(t, ctx)
		job := mustCreateJob(t, ctx, q, testutil.ID(project))
		run := baseRun(job, newID())
		run.Status = domain.RunStateRunning
		run.IdempotencyKey = "paused-key"
		mustCreateKeyedRun(t, ctx, q, run)
		require.NoError(t, q.UpdateRunStatus(ctx, run.ID, domain.RunStateRunning, domain.RunStatePaused, nil))
		return job, run
	}

	t.Run("a paused run keeps its idempotency key and blocks job delete", func(t *testing.T) {
		job, run := pausedRun(t, "project-paused-key")

		existing, err := q.GetRunByIdempotencyKey(ctx, job.ID, "paused-key")
		require.NoError(t, err)
		require.NotNil(t, existing)
		assert.Equal(t, run.ID, existing.ID)

		active, err := q.CountActiveRunsForJob(ctx, job.ID)
		require.NoError(t, err)
		assert.Equal(t, 1, active)
		require.ErrorIs(t, q.DeleteJob(ctx, scopedProject(job.ProjectID), job.ID), store.ErrJobHasActiveRuns)

		duplicate := baseRun(job, newID())
		duplicate.IdempotencyKey = "paused-key"
		require.Error(t, q.CreateRun(ctx, duplicate))
	})

	t.Run("RUNS-151 canceling the runs of a job cancels its paused run", func(t *testing.T) {
		job, run := pausedRun(t, "project-paused-cancel")

		canceled, err := q.CancelActiveRunsForJob(ctx, job.ID, "superseded")
		require.NoError(t, err)
		require.Len(t, canceled, 1)
		assert.Equal(t, run.ID, canceled[0].ID)
	})

	t.Run("RUNS-151 bulk cancel cancels a paused run", func(t *testing.T) {
		_, run := pausedRun(t, "project-paused-bulk")

		results, err := q.BulkCancelRuns(ctx, []string{run.ID}, time.Now(), "stop")
		require.NoError(t, err)
		require.Len(t, results, 1)
		assert.Equal(t, domain.RunStatePaused, results[0].PreviousStatus)
	})
}
