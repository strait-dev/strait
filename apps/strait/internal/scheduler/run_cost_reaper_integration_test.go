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

func TestIntegration_ReaperRecordsRunCost(t *testing.T) {
	t.Run("RUNS-146 a dead letter for a lost heartbeat records the run's cost once", func(t *testing.T) {
		ctx := context.Background()
		st := intTestStore(t)
		intTestClean(t, ctx)
		q := intTestQueue(t)
		pool := getTestDB(t).Pool

		job := intCreateJob(t, ctx, st, testutil.ID("proj-runs-146"), func(j *domain.Job) { j.MaxAttempts = 1 })
		run := &domain.JobRun{ID: intNewID(), JobID: job.ID, ProjectID: job.ProjectID}
		require.NoError(t, q.Enqueue(ctx, run))
		require.Len(t, intClaimRuns(t, ctx, q, 1), 1)
		testutil.MustRecordCall(t, ctx, st, run)
		intAgeAttempt(t, ctx, run.ID, time.Now().Add(-10*time.Minute))

		reaper := scheduler.NewReaper(st, time.Minute, 5*time.Minute, 30*24*time.Hour, 90*24*time.Hour, false, nil)
		reaper.ReapOnce(ctx)
		reaper.ReapOnce(ctx)

		got, err := st.GetRun(ctx, run.ID)
		require.NoError(t, err)
		require.Equal(t, domain.RunStateDeadLetter, got.Status)

		var rows int
		var micro int64
		require.NoError(t, pool.QueryRow(ctx,
			`SELECT count(*), COALESCE(sum(compute_cost_microusd), 0) FROM billing_cost_events WHERE run_id = $1::uuid`,
			run.ID).Scan(&rows, &micro))
		assert.Equal(t, 1, rows)
		assert.Equal(t, domain.HTTPRunCostMicroUSD, micro)
	})
}
