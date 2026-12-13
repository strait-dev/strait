//go:build integration

package workers

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"strait/internal/dispatch/workertask"
	"strait/internal/domain"
	"strait/internal/store"
)

func TestIntegration_RecoverDurableResultHandoffs_FinalizesPersistedResult_WRK075(t *testing.T) {
	ctx := context.Background()
	env := cleanIntegrationEnv(t, ctx)

	q := store.New(env.DB.Pool)
	projectID, workerID, runID, taskID := seedRunWithTask(t, ctx, q, env)
	marked, err := q.RecordWorkerAnswer(ctx, store.WorkerAnswer{
		TaskID: taskID, WorkerID: workerID, ProjectID: projectID, RunID: runID, Attempt: 1,
		Status: "success", Output: []byte(`{"recovered":true}`), DurationMS: 25,
	})
	require.NoError(t,

		err)
	require.True(t, marked.Stored)

	if _, err := env.DB.Pool.Exec(ctx, `UPDATE worker_tasks SET result_received_at = NOW() - INTERVAL '10 minutes' WHERE id = $1`, taskID); err != nil {
		require.Failf(t, "test failure",

			"age result handoff: %v", err)
	}

	finalizer := &storeRunFinalizer{q: q}
	RecoverLateResults(ctx, q, func() WorkerRunResultFinalizer { return finalizer }, time.Now().Add(-5*time.Minute))
	require.EqualValues(t, 1,
		finalizer.
			called.Load())

	run, err := q.GetRun(ctx, runID)
	require.NoError(t,

		err)
	require.Equal(t,
		domain.
			RunStateCompleted,

		run.Status)

	var output map[string]bool
	require.NoError(t,

		json.Unmarshal(run.
			Result, &output))
	require.True(t, output["recovered"])

	task, err := q.GetWorkerTask(ctx, taskID)
	require.NoError(t,

		err)
	require.Equal(t,
		domain.
			WorkerTaskStatusCompleted,

		task.
			Status)
}

func TestIntegration_RecoverDurableResultHandoffs_RetryableAfterFinalizerFailure(t *testing.T) {
	ctx := context.Background()
	env := cleanIntegrationEnv(t, ctx)

	q := store.New(env.DB.Pool)
	projectID, workerID, runID, taskID := seedRunWithTask(t, ctx, q, env)
	if marked, err := q.RecordWorkerAnswer(ctx, store.WorkerAnswer{
		TaskID: taskID, WorkerID: workerID, ProjectID: projectID, RunID: runID, Attempt: 1,
		Status: "failed", Error: "boom", DurationMS: 10,
	}); err != nil {
		require.Failf(t, "test failure",

			"RecordWorkerAnswer: %v", err)
	} else if !marked.Stored {
		require.Fail(t,

			"expected durable result handoff to be marked")
	}
	if _, err := env.DB.Pool.Exec(ctx, `UPDATE worker_tasks SET result_received_at = NOW() - INTERVAL '10 minutes' WHERE id = $1`, taskID); err != nil {
		require.Failf(t, "test failure",

			"age result handoff: %v", err)
	}

	RecoverLateResults(ctx, q, func() WorkerRunResultFinalizer {
		return failingFinalizer{}
	}, time.Now().Add(-5*time.Minute))

	task, err := q.GetWorkerTask(ctx, taskID)
	require.NoError(t,

		err)
	require.Equal(t,
		domain.
			WorkerTaskStatusResultReceived,

		task.Status,
	)
}

type failingFinalizer struct{}

func (failingFinalizer) FinalizeWorkerRunResult(context.Context, domain.WorkerTask, workertask.Result) (domain.WorkerTaskStatus, error) {
	return "", context.DeadlineExceeded
}

// lateStaleTask is a sweep's queries with a task that turns stale as the recovery
// starts, after anything the sweep could have read beforehand.
type lateStaleTask struct {
	*store.Queries
	arrive func(context.Context)
}

func (q lateStaleTask) RecoverStaleWorkerTasksExceptRefs(ctx context.Context, cutoff time.Time, reason string, active []store.ActiveWorkerRef) (store.LostWorkerTasks, error) {
	q.arrive(ctx)
	return q.Queries.RecoverStaleWorkerTasksExceptRefs(ctx, cutoff, reason, active)
}

func TestIntegration_SweepEnqueuesWhatItRequeues(t *testing.T) {
	t.Run("WRK-188 a task that turns stale during the sweep is requeued and enqueued by it", func(t *testing.T) {
		ctx := context.Background()
		env := cleanIntegrationEnv(t, ctx)
		q := store.New(env.DB.Pool)
		var runID string
		queries := lateStaleTask{Queries: q, arrive: func(context.Context) {
			var workerID string
			_, workerID, runID, _ = seedRunWithTask(t, ctx, q, env)
			_, err := env.DB.Pool.Exec(ctx, `UPDATE workers SET last_seen_at = NOW() - INTERVAL '1 hour' WHERE id = $1`, workerID)
			require.NoError(t, err)
		}}
		ready := &recordingReadyRunQueue{}

		sweepOnce(ctx, NewConnectionRegistry(), queries, time.Minute, ready)

		run, err := q.GetRun(ctx, runID)
		require.NoError(t, err)
		require.Equal(t, domain.RunStateQueued, run.Status)
		require.Equal(t, []string{runID}, ready.runIDs)
	})
}

// The worker of every case is connected and healthy: only the process that waited for the result
// can be lost, and its heartbeat of the attempt is the evidence.
func TestIntegration_SweepRecoversTasksOfADeadDispatcher(t *testing.T) {
	const lease = "20 seconds"
	for _, tc := range []struct {
		name      string
		silent    string
		recovered bool
	}{
		{"WRK-215 an attempt silent for a lease and a half is requeued", "31 seconds", true},
		{"WRK-216 an attempt silent for just over a lease still waits for the worker's report", "24 seconds", false},
		{"WRK-216 an attempt its dispatcher heartbeats is left alone", "1 second", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			env := cleanIntegrationEnv(t, ctx)
			q := store.New(env.DB.Pool)
			projectID, workerID, runID, taskID := seedRunWithTask(t, ctx, q, env)
			require.NoError(t, q.RenewWorkerStreamLease(ctx, workerID, projectID, time.Now().Add(time.Minute)))
			tag, err := env.DB.Pool.Exec(ctx, `UPDATE run_attempts
				SET lease_duration = $2::text::interval, heartbeat_at = now() - $3::text::interval
				WHERE run_id = $1 AND attempt_number = 1 AND outcome IS NULL`, runID, lease, tc.silent)
			require.NoError(t, err)
			require.EqualValues(t, 1, tag.RowsAffected(), "the run has one open attempt")
			ready := &recordingReadyRunQueue{}

			sweepOnce(ctx, NewConnectionRegistry(), q, time.Minute, ready)

			run, err := q.GetRun(ctx, runID)
			require.NoError(t, err)
			task, err := q.GetWorkerTask(ctx, taskID)
			require.NoError(t, err)
			if !tc.recovered {
				require.Equal(t, domain.RunStateRunning, run.Status)
				require.Equal(t, domain.WorkerTaskStatusAssigned, task.Status)
				require.Empty(t, ready.runIDs)
				return
			}
			require.Equal(t, domain.RunStateQueued, run.Status)
			require.Equal(t, 2, run.Attempt)
			require.Equal(t, domain.WorkerTaskStatusFailed, task.Status, "a late result of the lost attempt is refused")
			require.Equal(t, []string{runID}, ready.runIDs)
		})
	}
}
