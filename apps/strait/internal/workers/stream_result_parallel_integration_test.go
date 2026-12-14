//go:build integration

package workers

import (
	"context"
	"io"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/sourcegraph/conc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
	workerv1 "strait/internal/workers/proto/workerv1"
)

// seedAnotherTask gives the worker of seedRunWithTask a second run.
func seedAnotherTask(t *testing.T, ctx context.Context, q *store.Queries, projectID, workerID string) (runID, taskID string) {
	t.Helper()
	job := testutil.MustCreateJob(t, ctx, q, &testutil.JobOpts{ProjectID: &projectID})
	running := domain.RunStateRunning
	run := testutil.BuildRun(job, &testutil.RunOpts{Status: &running})
	run.ExecutionMode = domain.ExecutionModeWorker
	require.NoError(t, q.CreateRun(ctx, run))
	taskID = uuid.Must(uuid.NewV7()).String()
	require.NoError(t, q.CreateWorkerTask(ctx, &domain.WorkerTask{
		ID: taskID, WorkerID: workerID, RunID: run.ID, ProjectID: projectID, Attempt: 1, Status: domain.WorkerTaskStatusAssigned,
	}))
	return run.ID, taskID
}

// holdTask blocks every write of the task until the returned function is called.
func holdTask(t *testing.T, env *testutil.TestEnv, taskID string) (release func()) {
	t.Helper()
	ctx := context.Background()
	tx, err := env.DB.Pool.Begin(ctx)
	require.NoError(t, err)
	_, err = tx.Exec(ctx, `SELECT 1 FROM worker_tasks WHERE id = $1 FOR UPDATE`, taskID)
	require.NoError(t, err)
	t.Cleanup(func() { _ = tx.Rollback(ctx) })
	return func() { require.NoError(t, tx.Rollback(ctx)) }
}

func taskResultMessage(result *workerv1.TaskResult) *workerv1.WorkerMessage {
	return &workerv1.WorkerMessage{Payload: &workerv1.WorkerMessage_TaskResult{TaskResult: result}}
}

func TestIntegration_ResultsOfOneStreamDoNotWaitForEachOther(t *testing.T) {
	ctx := context.Background()

	type fixture struct {
		q                             *store.Queries
		env                           *testutil.TestEnv
		stream                        *unitWorkerStream
		gate                          *streamHandlerGate
		streamErr                     chan error
		heldRun, heldTask, run2, task string
	}
	start := func(t *testing.T) fixture {
		t.Helper()
		env := cleanIntegrationEnv(t, ctx)
		f := fixture{q: store.New(env.DB.Pool), env: env, gate: &streamHandlerGate{}, streamErr: make(chan error, 8)}
		var projectID, workerID string
		projectID, workerID, f.heldRun, f.heldTask = seedRunWithTask(t, ctx, f.q, env)
		f.run2, f.task = seedAnotherTask(t, ctx, f.q, projectID, workerID)
		streamCtx, cancel := context.WithCancel(ctx)
		f.stream = newUnitWorkerStream(streamCtx)
		var wg conc.WaitGroup
		svc := fallbackService(f.q)
		svc.resultWrites = make(chan struct{}, maxExtraResultWrites)
		svc.startWorkerRecvLoop(streamCtx, f.gate, &wg, f.streamErr, f.stream, workerID, projectID, newWorkerStreamGuard(nil))
		t.Cleanup(func() {
			cancel()
			wg.Wait()
		})
		return f
	}
	status := func(t *testing.T, f fixture, taskID string) domain.WorkerTaskStatus {
		t.Helper()
		task, err := f.q.GetWorkerTask(ctx, taskID)
		require.NoError(t, err)
		return task.Status
	}

	t.Run("WRK-212 a result is stored while the one before it waits for a lock", func(t *testing.T) {
		f := start(t)
		release := holdTask(t, f.env, f.heldTask)

		f.stream.recvCh <- taskResultMessage(assignedTaskResult(f.heldRun, f.heldTask, "success"))
		sent := time.Now()
		f.stream.recvCh <- taskResultMessage(assignedTaskResult(f.run2, f.task, "success"))
		assert.Eventually(t, func() bool { return status(t, f, f.task) == domain.WorkerTaskStatusCompleted }, 3*time.Second, 5*time.Millisecond)
		t.Logf("the second result was stored after %s", time.Since(sent))

		release()
		assert.Eventually(t, func() bool { return status(t, f, f.heldTask) == domain.WorkerTaskStatusCompleted }, 5*time.Second, 10*time.Millisecond)
	})

	t.Run("WRK-212 the end of the stream waits for every result it received", func(t *testing.T) {
		f := start(t)
		release := holdTask(t, f.env, f.heldTask)
		f.stream.recvCh <- taskResultMessage(assignedTaskResult(f.heldRun, f.heldTask, "success"))
		close(f.stream.recvCh)
		require.ErrorIs(t, requireLoopErr(t, f.streamErr), io.EOF)

		closed := make(chan struct{})
		var closing conc.WaitGroup
		closing.Go(func() {
			f.gate.closeAndWait()
			close(closed)
		})
		select {
		case <-closed:
			assert.Fail(t, "cleanup would requeue a run whose result is being stored")
		case <-time.After(200 * time.Millisecond):
		}
		release()
		closing.Wait()

		assert.Equal(t, domain.WorkerTaskStatusCompleted, status(t, f, f.heldTask))
	})

	t.Run("WRK-212 a second result of a run waits for the first", func(t *testing.T) {
		f := start(t)
		release := holdTask(t, f.env, f.heldTask)
		f.stream.recvCh <- taskResultMessage(assignedTaskResult(f.heldRun, f.heldTask, "success"))
		late := assignedTaskResult(f.heldRun, f.heldTask, "failed")
		late.ErrorMessage = "sent twice"
		f.stream.recvCh <- taskResultMessage(late)
		time.Sleep(200 * time.Millisecond)
		release()
		close(f.stream.recvCh)
		require.ErrorIs(t, requireLoopErr(t, f.streamErr), io.EOF)
		f.gate.closeAndWait()

		assert.Equal(t, domain.WorkerTaskStatusCompleted, status(t, f, f.heldTask))
		run, err := f.q.GetRun(ctx, f.heldRun)
		require.NoError(t, err)
		assert.Equal(t, domain.RunStateCompleted, run.Status, "the first result counts")
	})
}
