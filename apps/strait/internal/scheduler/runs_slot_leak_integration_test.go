//go:build integration

package scheduler_test

import (
	"context"
	"testing"
	"time"

	"strait/internal/domain"
	"strait/internal/scheduler"
	"strait/internal/testutil"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestIntegration_RunsSlotOfADeadWorkerIsReleased(t *testing.T) {
	t.Run("RUNS-193 a limit slot held by a worker that died is released by the reaper and the limit admits the next run", func(t *testing.T) {
		ctx := context.Background()
		st := intTestStore(t)
		intTestClean(t, ctx)
		q := intTestQueue(t)
		pool := getTestDB(t).Pool

		job := intCreateJob(t, ctx, st, testutil.ID("proj-runs-193"))
		held := &domain.JobRun{ID: intNewID(), JobID: job.ID, ProjectID: job.ProjectID}
		waiting := &domain.JobRun{ID: intNewID(), JobID: job.ID, ProjectID: job.ProjectID}
		require.NoError(t, q.Enqueue(ctx, held))

		_, err := pool.Exec(ctx, `UPDATE job_run_state SET job_max_concurrency = 1 WHERE job_id = $1`, job.ID)
		require.NoError(t, err)

		claimed := intClaimRuns(t, ctx, q, 1)
		require.Len(t, claimed, 1)
		require.Equal(t, held.ID, claimed[0].ID)

		require.NoError(t, q.Enqueue(ctx, waiting))
		_, err = pool.Exec(ctx, `UPDATE job_run_state SET job_max_concurrency = 1 WHERE job_id = $1`, job.ID)
		require.NoError(t, err)
		require.NoError(t, q.ForceTick(ctx, "http"))
		blocked, err := q.DequeueN(ctx, 1)
		require.NoError(t, err)
		assert.Empty(t, blocked, "the live slot blocks the second run")

		stale := time.Now().Add(-10 * time.Minute)
		_, err = pool.Exec(ctx, `
			UPDATE job_run_state
			SET status = $2, started_at = $3, heartbeat_at = $4, finished_at = NULL, updated_at = NOW()
			WHERE run_id = $1`, held.ID, domain.RunStateRunning, stale.Add(-5*time.Minute), stale)
		require.NoError(t, err)
		_, err = pool.Exec(ctx, `INSERT INTO job_run_heartbeats (run_id, heartbeat_at, cleared) VALUES ($1, $2, FALSE)`, held.ID, stale)
		require.NoError(t, err)

		scheduler.NewReaper(st, time.Second, 5*time.Minute, 30*24*time.Hour, 90*24*time.Hour, false, nil).ReapOnce(ctx)

		var active int
		require.NoError(t, pool.QueryRow(ctx, `
			SELECT count(*)
			FROM job_run_active_claims c
			JOIN job_run_state s ON s.run_id = c.run_id AND s.ready_generation = c.ready_generation
			LEFT JOIN job_run_terminal_state t ON t.run_id = c.run_id
			WHERE s.job_id = $1 AND t.run_id IS NULL`, job.ID).Scan(&active))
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
