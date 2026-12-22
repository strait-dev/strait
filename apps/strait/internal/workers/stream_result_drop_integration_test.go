//go:build integration

package workers

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/dispatch/workertask"
	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
)

// TestIntegration_ResultThenDrop covers a worker that sends its result and
// closes the stream at once: the stream context is already cancelled when the
// result handler runs.
func TestIntegration_ResultThenDrop(t *testing.T) {
	ctx := context.Background()
	env := cleanIntegrationEnv(t, ctx)
	q := store.New(env.DB.Pool)
	projectID, workerID, runID, taskID := seedRunWithTask(t, ctx, q, env)

	svc := fallbackService(q)
	resultCh, ok := svc.resultChannels.tryRegister(runID, projectID, workerID, taskID, 1)
	require.True(t, ok)

	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	require.NoError(t, svc.handleTaskResult(cancelled, workerID, projectID, assignedTaskResult(runID, taskID, "success")))

	t.Run("DUR-045 a result received on a dropped stream reaches the waiting dispatcher", func(t *testing.T) {
		select {
		case got := <-resultCh:
			require.NotNil(t, got)
			assert.Equal(t, workertask.StatusSuccess, got.status)
		case <-time.After(5 * time.Second):
			require.Fail(t, "the result was lost: the dispatcher never received it")
		}
		task, err := q.GetWorkerTask(ctx, taskID)
		require.NoError(t, err)
		assert.Equal(t, domain.WorkerTaskStatusResultReceived, task.Status)
	})

	t.Run("DUR-045 disconnect cleanup does not requeue a run whose result was received", func(t *testing.T) {
		svc.finalizeDisconnect(&ConnectedWorker{ProjectID: projectID, WorkerID: workerID})

		run, err := q.GetRun(ctx, runID)
		require.NoError(t, err)
		assert.Equal(t, domain.RunStateRunning, run.Status, "the run was requeued after its result arrived")
		task, err := q.GetWorkerTask(ctx, taskID)
		require.NoError(t, err)
		assert.Equal(t, domain.WorkerTaskStatusResultReceived, task.Status)
	})
}

// TestIntegration_DisconnectReleasesWaitingDispatcher covers a worker that
// disconnects while a dispatcher waits for its result: the requeued run must
// be dispatchable again at once, not rejected until the old wait times out.
func TestIntegration_DisconnectReleasesWaitingDispatcher(t *testing.T) {
	ctx := context.Background()
	env := cleanIntegrationEnv(t, ctx)
	q := store.New(env.DB.Pool)
	projectID, workerID, runID, taskID := seedRunWithTask(t, ctx, q, env)

	svc := fallbackService(q)
	resultCh, ok := svc.resultChannels.tryRegister(runID, projectID, workerID, taskID, 1)
	require.True(t, ok)

	svc.finalizeDisconnect(&ConnectedWorker{ProjectID: projectID, WorkerID: workerID})

	t.Run("DUR-045 the dispatcher waiting on a disconnected worker is released and the run can be dispatched again", func(t *testing.T) {
		select {
		case _, open := <-resultCh:
			assert.False(t, open)
		case <-time.After(5 * time.Second):
			require.Fail(t, "the waiting dispatcher was not released")
		}
		_, ok := svc.resultChannels.tryRegister(runID, projectID, "worker-next", testutil.ID("assignment-next"), 2)
		assert.True(t, ok, "the requeued run was rejected as already registered")
	})
}
