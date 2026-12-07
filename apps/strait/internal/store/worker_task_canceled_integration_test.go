//go:build integration

package store_test

import (
	"context"
	"testing"

	"strait/internal/domain"
	"strait/internal/testutil"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Recording the assignment is the last write before a run is sent to a worker, so it refuses a
// run canceled since its claim and nothing is recorded or sent.
func TestCreateWorkerTask_RefusesACanceledRun(t *testing.T) {
	t.Run("RUNS-152 a canceled run gets no worker task", func(t *testing.T) {
		ctx := context.Background()
		q := mustStore(t)
		mustClean(t, ctx)

		job := mustCreateJob(t, ctx, q, testutil.ID("project-worker-task-canceled"))
		workerID := "worker-canceled-run"
		require.NoError(t, q.RegisterWorker(ctx, &domain.Worker{
			ID: workerID, ProjectID: job.ProjectID, QueueName: "default", Hostname: "host", Version: "1.0",
			Status: domain.WorkerStatusActive,
		}))
		run := baseRun(job, newID())
		run.Status = domain.RunStateRunning
		run.ExecutionMode = domain.ExecutionModeWorker
		require.NoError(t, q.CreateRun(ctx, run))
		require.NoError(t, q.UpdateRunStatus(ctx, run.ID, domain.RunStateRunning, domain.RunStateCanceled, nil))

		err := q.CreateWorkerTask(ctx, &domain.WorkerTask{
			ID: newID(), WorkerID: workerID, RunID: run.ID, ProjectID: job.ProjectID,
			Status: domain.WorkerTaskStatusAssigned,
		})

		require.ErrorIs(t, err, domain.ErrRunCanceled)
		var tasks int
		require.NoError(t, testDB.Pool.QueryRow(ctx, `SELECT count(*) FROM worker_tasks WHERE run_id = $1`, run.ID).Scan(&tasks))
		assert.Zero(t, tasks)
	})
}
