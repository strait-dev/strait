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

// The admission counts take the running runs from their slots. A worker that dies leaves its slots
// behind until the reaper moves its runs, and the counts have to follow the runs all the way.
func TestIntegration_AdmissionCountsFollowTheRunsOfADeadWorker(t *testing.T) {
	ctx := context.Background()
	st := intTestStore(t)
	intTestClean(t, ctx)
	q := intTestQueue(t)
	pool := getTestDB(t).Pool
	job := intCreateJob(t, ctx, st, testutil.ID("proj-dead-worker-counts"), func(*domain.Job) {})
	for range 5 {
		require.NoError(t, q.Enqueue(ctx, &domain.JobRun{ID: intNewID(), JobID: job.ID, ProjectID: job.ProjectID}))
	}

	requireCounts := func(t *testing.T, wantExecuting int) {
		t.Helper()
		var queued, executing int
		require.NoError(t, pool.QueryRow(ctx, `
			SELECT count(*) FILTER (WHERE state IN ('queued', 'scheduled')), count(*) FILTER (WHERE state = 'running')
			FROM runs WHERE project_id = $1`, job.ProjectID).Scan(&queued, &executing))
		require.Equal(t, wantExecuting, executing)
		gotQueued, gotExecuting, err := st.CountProjectAdmissionRuns(ctx, job.ProjectID)
		require.NoError(t, err)
		assert.Equal(t, queued, gotQueued)
		assert.Equal(t, executing, gotExecuting)
	}

	t.Run("RUNS-448 while the dead worker's claims are still open", func(t *testing.T) {
		for _, run := range intClaimRuns(t, ctx, q, 3) {
			intAgeAttempt(t, ctx, run.ID, time.Now().Add(-10*time.Minute))
		}
		requireCounts(t, 3)
	})
	t.Run("RUNS-448 after the reaper took the runs back", func(t *testing.T) {
		scheduler.NewReaper(st, time.Second, 5*time.Minute, 30*24*time.Hour, 90*24*time.Hour, false, nil).ReapOnce(ctx)
		requireCounts(t, 0)
	})
}
