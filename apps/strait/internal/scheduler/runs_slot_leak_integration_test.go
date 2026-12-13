//go:build integration

package scheduler_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/scheduler"
	"strait/internal/testutil"
)

func TestIntegration_RunsSlotOfADeadWorkerIsReleased(t *testing.T) {
	t.Run("RUNS-193 a limit slot held by a worker that died is released by the reaper and the limit admits the next run", func(t *testing.T) {
		ctx := context.Background()
		st := intTestStore(t)
		intTestClean(t, ctx)
		q := intTestQueue(t)
		pool := getTestDB(t).Pool

		job := intCreateJob(t, ctx, st, testutil.ID("proj-runs-193"), func(j *domain.Job) {
			j.MaxConcurrency = 1
		})
		held := &domain.JobRun{ID: intNewID(), JobID: job.ID, ProjectID: job.ProjectID}
		waiting := &domain.JobRun{ID: intNewID(), JobID: job.ID, ProjectID: job.ProjectID}
		require.NoError(t, q.Enqueue(ctx, held))

		claimed := intClaimRuns(t, ctx, q, 1)
		require.Len(t, claimed, 1)
		require.Equal(t, held.ID, claimed[0].ID)

		require.NoError(t, q.Enqueue(ctx, waiting))
		require.NoError(t, q.ForceTick(ctx, "http"))
		blocked, err := q.DequeueN(ctx, 1)
		require.NoError(t, err)
		assert.Empty(t, blocked, "the live slot blocks the second run")

		intAgeAttempt(t, ctx, held.ID, time.Now().Add(-10*time.Minute))

		scheduler.NewReaper(st, time.Second, 5*time.Minute, 30*24*time.Hour, 90*24*time.Hour, false, nil).ReapOnce(ctx)

		var active int
		require.NoError(t, pool.QueryRow(ctx,
			`SELECT count(*) FROM run_slots WHERE definition_id = $1::uuid`, job.ID).Scan(&active))
		assert.Zero(t, active, "the dead worker's slot is gone")

		_, err = pool.Exec(ctx, `UPDATE strait_pgque_ready_events SET emitted_at = emitted_at - interval '1 minute'`)
		require.NoError(t, err)
		_, err = q.ReconcileReadyRuns(ctx, 100)
		require.NoError(t, err)
		next := intClaimRuns(t, ctx, q, 1)
		require.Len(t, next, 1, "the limit honors the freed slot")
		assert.Equal(t, waiting.ID, next[0].ID)
	})
}
