//go:build integration

package scheduler_test

import (
	"context"
	"testing"
	"time"

	"strait/internal/domain"
	"strait/internal/scheduler"
	"strait/internal/testutil"

	"github.com/sourcegraph/conc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestIntegration_RunsReaperOnTwoNodes(t *testing.T) {
	t.Run("RUNS-270 two nodes reaping the same stale runs move each run once", func(t *testing.T) {
		ctx := context.Background()
		st := intTestStore(t)
		intTestClean(t, ctx)
		q := intTestQueue(t)
		pool := getTestDB(t).Pool

		job := intCreateJob(t, ctx, st, testutil.ID("proj-runs-270"))
		const total = 6
		ids := make([]string, 0, total)
		for range total {
			run := &domain.JobRun{ID: intNewID(), JobID: job.ID, ProjectID: job.ProjectID}
			require.NoError(t, q.Enqueue(ctx, run))
			ids = append(ids, run.ID)
		}
		claimed := intClaimRuns(t, ctx, q, total)
		require.Len(t, claimed, total)

		stale := time.Now().Add(-10 * time.Minute)
		for _, id := range ids {
			_, err := pool.Exec(ctx, `
				UPDATE job_run_state
				SET status = $2, started_at = $3, heartbeat_at = $4, finished_at = NULL, updated_at = NOW()
				WHERE run_id = $1`, id, domain.RunStateRunning, stale.Add(-5*time.Minute), stale)
			require.NoError(t, err)
			_, err = pool.Exec(ctx, `INSERT INTO job_run_heartbeats (run_id, heartbeat_at, cleared) VALUES ($1, $2, FALSE)`, id, stale)
			require.NoError(t, err)
		}

		runCtx, stop := context.WithCancel(ctx)
		var wg conc.WaitGroup
		for range 2 {
			reaper := scheduler.NewReaper(st, 50*time.Millisecond, 5*time.Minute, 30*24*time.Hour, 90*24*time.Hour, false, nil).
				WithAdvisoryLocker(st)
			wg.Go(func() { reaper.Run(runCtx) })
		}
		require.Eventually(t, func() bool {
			var moved int
			return pool.QueryRow(ctx, `SELECT count(*) FROM job_retries WHERE run_id = ANY($1) AND cleared = FALSE`, ids).Scan(&moved) == nil && moved >= total
		}, 20*time.Second, 50*time.Millisecond, "the stale runs are reaped")
		time.Sleep(500 * time.Millisecond)
		stop()
		wg.Wait()

		for _, id := range ids {
			got, err := st.GetRun(ctx, id)
			require.NoError(t, err)
			assert.Equal(t, domain.RunStateQueued, got.Status, "run %s is requeued for its retry", id)
			assert.EqualValues(t, 2, got.Attempt, "run %s moved exactly once", id)

			var retries int
			require.NoError(t, pool.QueryRow(ctx,
				`SELECT count(*) FROM job_retries WHERE run_id = $1 AND cleared = FALSE AND attempt = 2`, id).Scan(&retries))
			assert.Equal(t, 1, retries, "run %s has one retry scheduled", id)
		}
	})
}
