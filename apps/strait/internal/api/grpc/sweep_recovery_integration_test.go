//go:build integration

package grpc

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

func TestIntegration_RecoverDurableResultHandoffs_FinalizesPersistedResult_WRK075(t *testing.T) {
	ctx := context.Background()
	env := cleanIntegrationEnv(t, ctx)

	q := store.New(env.DB.Pool)
	projectID, workerID, runID, taskID := seedRunWithTask(t, ctx, q, env)
	marked, err := q.MarkWorkerTaskResultReceivedByAssignment(
		ctx,
		taskID,
		workerID,
		projectID,
		runID,
		1,
		"success",
		"",
		[]byte(`{"recovered":true}`),
		25,
	)
	require.NoError(t,

		err)
	require.True(t, marked)

	if _, err := env.DB.Pool.Exec(ctx, `UPDATE worker_tasks SET result_received_at = NOW() - INTERVAL '10 minutes' WHERE id = $1`, taskID); err != nil {
		require.Failf(t, "test failure",

			"age result handoff: %v", err)
	}

	finalizer := &storeRunFinalizer{q: q}
	recoverDurableResultHandoffs(ctx, q, func() WorkerRunResultFinalizer { return finalizer }, time.Now().Add(-5*time.Minute))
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
	if marked, err := q.MarkWorkerTaskResultReceivedByAssignment(ctx, taskID, workerID, projectID, runID, 1, "failed", "boom", nil, 10); err != nil {
		require.Failf(t, "test failure",

			"MarkWorkerTaskResultReceivedByAssignment: %v", err)
	} else if !marked {
		require.Fail(t,

			"expected durable result handoff to be marked")
	}
	if _, err := env.DB.Pool.Exec(ctx, `UPDATE worker_tasks SET result_received_at = NOW() - INTERVAL '10 minutes' WHERE id = $1`, taskID); err != nil {
		require.Failf(t, "test failure",

			"age result handoff: %v", err)
	}

	recoverDurableResultHandoffs(ctx, q, func() WorkerRunResultFinalizer {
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

func (failingFinalizer) FinalizeWorkerRunResult(context.Context, string, string, string, json.RawMessage) (domain.WorkerTaskStatus, error) {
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

		sweepOnce(ctx, NewConnectionRegistry(), queries, time.Minute, nil, ready)

		run, err := q.GetRun(ctx, runID)
		require.NoError(t, err)
		require.Equal(t, domain.RunStateQueued, run.Status)
		require.Equal(t, []string{runID}, ready.runIDs)
	})
}
