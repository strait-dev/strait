//go:build integration

package workers

import (
	"context"
	"encoding/json"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/dispatch/workertask"
	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
	"strait/internal/testutil/tasks"
	workerv1 "strait/internal/workers/proto/workerv1"
)

// seedRunWithTask inserts a project, job, executing run, and an assigned
// worker_tasks row so handleTaskResult fallback has a real graph to operate
// on. Returns the IDs needed by the assertion.
func seedRunWithTask(t *testing.T, ctx context.Context, q *store.Queries, env *testutil.TestEnv) (projectID, workerID, runID, taskID string) {
	t.Helper()

	projectID = testutil.ID("proj-" + uuid.Must(uuid.NewV7()).String())
	workerID = "worker-" + uuid.Must(uuid.NewV7()).String()
	runID = uuid.Must(uuid.NewV7()).String()
	taskID = uuid.Must(uuid.NewV7()).String()
	require.NoError(t,

		q.CreateProject(ctx,
			&domain.Project{
				ID:    projectID,
				OrgID: "org-1",
				Name:  "fallback-test",
			}))

	job := testutil.MustCreateJob(t, ctx, q, &testutil.JobOpts{
		ProjectID: &projectID,
	})

	// Insert a run in StatusExecuting (matches the precondition for
	// UpdateRunStatus from executing -> terminal).
	executing := domain.RunStateRunning
	run := testutil.BuildRun(job, &testutil.RunOpts{
		ID:     &runID,
		Status: &executing,
	})
	run.ExecutionMode = domain.ExecutionModeWorker
	require.NoError(t,

		q.CreateRun(ctx, run))

	// CreateRun may set its own initial status; force executing for the test.
	if err := q.UpdateRunStatus(ctx, runID, run.Status, domain.RunStateRunning, map[string]any{
		"started_at": time.Now(),
	}); err != nil {
		// Already-executing or matching state is fine.
		t.Logf("UpdateRunStatus to executing returned: %v (continuing)", err)
	}
	require.NoError(t,

		q.RegisterWorker(ctx,
			&domain.Worker{
				ID:        workerID,
				ProjectID: projectID,
				QueueName: "default", Hostname: "h",

				Version: "1.0", Status: domain.WorkerStatusActive,
			},
		))
	require.NoError(t,

		q.CreateWorkerTask(
			ctx, &domain.WorkerTask{
				ID: taskID, WorkerID: workerID,
				RunID: runID, ProjectID: projectID,

				Status: domain.WorkerTaskStatusAssigned,
			}))

	// Insert worker row so worker_tasks FK (if any) is satisfied.

	return projectID, workerID, runID, taskID
}

func assignedTaskResult(runID, taskID, status string) *workerv1.TaskResult {
	return &workerv1.TaskResult{
		RunId:        runID,
		Status:       status,
		AssignmentId: taskID,
		Attempt:      1,
	}
}

// storeRunFinalizer moves the run the way the executor does for a first and only
// attempt, which is all these tests need of it.
type storeRunFinalizer struct {
	q      *store.Queries
	called atomic.Int64
}

func (f *storeRunFinalizer) FinalizeWorkerRunResult(ctx context.Context, task domain.WorkerTask, result workertask.Result) (domain.WorkerTaskStatus, error) {
	f.called.Add(1)
	runID := task.RunID
	fields := map[string]any{"finished_at": time.Now()}
	if result.Succeeded() {
		if len(result.Output) > 0 {
			fields["result"] = result.Output
		}
		if err := f.q.UpdateRunStatus(ctx, runID, domain.RunStateRunning, domain.RunStateCompleted, fields); err != nil {
			return "", err
		}
		return domain.WorkerTaskStatusCompleted, nil
	}
	if result.Error != "" {
		fields["error"] = result.Error
	}
	fields["failure_reason"] = domain.FailureReasonJobError
	if err := f.q.UpdateRunStatus(ctx, runID, domain.RunStateRunning, domain.RunStateFailed, fields); err != nil {
		return "", err
	}
	return domain.WorkerTaskStatusFailed, nil
}

// fallbackService builds a workerService wired to a real DB / no-op pub for
// fallback-path tests. No dispatch waits, so every TaskResult goes to the
// finalizer.
func fallbackService(q *store.Queries) *workerService {
	return withFinalizer(&workerService{
		queries:         q,
		pub:             &noopPublisher{},
		registry:        NewConnectionRegistry(),
		resultChannels:  NewResultChannelRegistry(), // never registered for the runID
		tokenSigningKey: testTokenSigningKey,
	}, &storeRunFinalizer{q: q})
}

func withFinalizer(svc *workerService, finalizer WorkerRunResultFinalizer) *workerService {
	var value atomic.Value
	value.Store(finalizer)
	svc.runFinalizer = &value
	return svc
}

type finalizerCall struct {
	task         domain.WorkerTask
	runID        string
	status       string
	errorMessage string
	output       json.RawMessage
}

type recordingRunFinalizer struct {
	calls      []finalizerCall
	taskStatus domain.WorkerTaskStatus
	err        error
}

func (f *recordingRunFinalizer) FinalizeWorkerRunResult(_ context.Context, task domain.WorkerTask, result workertask.Result) (domain.WorkerTaskStatus, error) {
	copied := json.RawMessage(nil)
	if len(result.Output) > 0 {
		copied = append(json.RawMessage(nil), result.Output...)
	}
	f.calls = append(f.calls, finalizerCall{
		task:         task,
		runID:        task.RunID,
		status:       result.Status,
		errorMessage: result.Error,
		output:       copied,
	})
	if f.err != nil {
		return "", f.err
	}
	if f.taskStatus != "" {
		return f.taskStatus, nil
	}
	if result.Succeeded() {
		return domain.WorkerTaskStatusCompleted, nil
	}
	return domain.WorkerTaskStatusFailed, nil
}

func fallbackServiceWithFinalizer(q *store.Queries, finalizer WorkerRunResultFinalizer) *workerService {
	return withFinalizer(fallbackService(q), finalizer)
}

// TestIntegration_HandleTaskResult_Fallback_SuccessUpdatesWorkerTask asserts
// that a late TaskResult arriving when no dispatcher is waiting transitions
// the worker_tasks row to "completed", not just the run row. Regression for
// the bug where the fallback only updated runs and left tasks stuck in
// "assigned".
func TestIntegration_HandleTaskResult_Fallback_SuccessUpdatesWorkerTask(t *testing.T) {
	ctx := context.Background()
	env := cleanIntegrationEnv(t, ctx)

	q := store.New(env.DB.Pool)
	projectID, workerID, runID, taskID := seedRunWithTask(t, ctx, q, env)

	svc := fallbackService(q)

	tr := assignedTaskResult(runID, taskID, "success")
	tr.OutputJson = []byte(`{"worker":"result"}`)
	require.NoError(t,

		svc.handleTaskResult(ctx, workerID,
			projectID,
			tr))

	// Worker task must now be completed.
	got, err := q.GetWorkerTask(ctx, taskID)
	require.NoError(t,

		err)
	require.Equal(t,
		domain.
			WorkerTaskStatusCompleted,

		got.
			Status)

	run, err := q.GetRun(ctx, runID)
	require.NoError(t,

		err)

	var result map[string]string
	require.NoError(t,

		json.Unmarshal(run.
			Result, &result))
	require.Equal(t,
		"result",

		result["worker"])
}

func TestIntegration_HandleTaskResult_Fallback_DoesNotCompleteTaskWhenRunUpdateFails(t *testing.T) {
	ctx := context.Background()
	env := cleanIntegrationEnv(t, ctx)

	q := store.New(env.DB.Pool)
	projectID, workerID, runID, taskID := seedRunWithTask(t, ctx, q, env)
	if _, err := env.DB.Pool.Exec(ctx, `
		UPDATE runs
		SET state = $1, finished_at = NOW(), result = $2::jsonb
		WHERE id = $3
	`, domain.RunStateCanceled, json.RawMessage(`{"already":true}`), runID); err != nil {
		require.Failf(t, "test failure",

			"force run terminal: %v", err)
	}

	svc := fallbackService(q)
	tr := assignedTaskResult(runID, taskID, "success")
	tr.OutputJson = []byte(`{"worker":"late"}`)
	require.NoError(t,

		svc.handleTaskResult(ctx, workerID,
			projectID,
			tr))

	got, err := q.GetWorkerTask(ctx, taskID)
	require.NoError(t,

		err)
	require.Equal(t,
		domain.
			WorkerTaskStatusResultReceived,

		got.Status,
	)
}

func TestIntegration_HandleTaskResult_Fallback_UsesRunFinalizerForSuccess(t *testing.T) {
	ctx := context.Background()
	env := cleanIntegrationEnv(t, ctx)

	q := store.New(env.DB.Pool)
	projectID, workerID, runID, taskID := seedRunWithTask(t, ctx, q, env)
	finalizer := &recordingRunFinalizer{}
	svc := fallbackServiceWithFinalizer(q, finalizer)

	tr := assignedTaskResult(runID, taskID, "success")
	tr.OutputJson = []byte(`{"worker":"result"}`)
	require.NoError(t,

		svc.handleTaskResult(ctx, workerID,
			projectID,
			tr))
	require.Len(t, finalizer.
		calls,
		1)

	call := finalizer.calls[0]
	require.False(t,
		call.
			runID !=
			runID ||
			call.status !=
				"success" ||
			string(call.
				output) !=
				`{"worker":"result"}`,
	)

	task, err := q.GetWorkerTask(ctx, taskID)
	require.NoError(t,

		err)
	require.Equal(t,
		domain.
			WorkerTaskStatusCompleted,

		task.
			Status)

	run, err := q.GetRun(ctx, runID)
	require.NoError(t,

		err)
	require.Equal(t,
		domain.
			RunStateRunning,

		run.Status)
}

func TestIntegration_HandleTaskResult_Fallback_InvalidSuccessOutputRoutesFailure_WRK080(t *testing.T) {
	ctx := context.Background()
	env := cleanIntegrationEnv(t, ctx)

	q := store.New(env.DB.Pool)
	projectID, workerID, runID, taskID := seedRunWithTask(t, ctx, q, env)
	finalizer := &recordingRunFinalizer{}
	svc := fallbackServiceWithFinalizer(q, finalizer)

	tr := assignedTaskResult(runID, taskID, "success")
	tr.OutputJson = []byte(`{"worker":`)
	require.NoError(t,

		svc.handleTaskResult(ctx, workerID,
			projectID,
			tr))
	require.Len(t, finalizer.
		calls,
		1)

	call := finalizer.calls[0]
	require.False(t,
		call.
			runID !=
			runID ||
			call.status !=
				"failed" ||
			call.errorMessage !=
				invalidWorkerOutputError ||
			call.output !=
				nil)

	task, err := q.GetWorkerTask(ctx, taskID)
	require.NoError(t,

		err)
	require.Equal(t,
		domain.
			WorkerTaskStatusFailed,

		task.Status,
	)
}

func TestIntegration_HandleTaskResult_Fallback_FinalizerErrorLeavesTheResultToTheSweep_WRK089(t *testing.T) {
	ctx := context.Background()
	env := cleanIntegrationEnv(t, ctx)

	q := store.New(env.DB.Pool)
	projectID, workerID, runID, taskID := seedRunWithTask(t, ctx, q, env)
	svc := fallbackServiceWithFinalizer(q, &recordingRunFinalizer{err: errors.New("finalizer failed")})

	tr := assignedTaskResult(runID, taskID, "success")
	require.NoError(t,

		svc.handleTaskResult(ctx, workerID,
			projectID,
			tr))

	task, err := q.GetWorkerTask(ctx, taskID)
	require.NoError(t,

		err)
	require.Equal(t,
		domain.
			WorkerTaskStatusResultReceived,

		task.
			Status)
}

func TestIntegration_HandleAck_MarksOpenWorkerTaskAccepted(t *testing.T) {
	ctx := context.Background()
	env := cleanIntegrationEnv(t, ctx)

	q := store.New(env.DB.Pool)
	projectID, workerID, runID, taskID := seedRunWithTask(t, ctx, q, env)
	svc := fallbackService(q)

	msg := &workerv1.WorkerMessage{
		Payload: &workerv1.WorkerMessage_Ack{
			Ack: &workerv1.Acknowledged{Id: runID},
		},
	}
	require.NoError(t,

		svc.handleWorkerMessage(ctx, workerID,
			projectID,
			msg,
		))

	task, err := q.GetWorkerTask(ctx, taskID)
	require.NoError(t,

		err)
	require.Equal(t,
		domain.
			WorkerTaskStatusAccepted,

		task.
			Status)
	require.NotNil(t,

		task.AcceptedAt,
	)
}

// Until the executor is wired, which is a moment at startup, the server stores a
// result nobody waits for and the sweep finalizes it.
func TestIntegration_AResultBeforeTheFinalizerIsWired(t *testing.T) {
	for name, tc := range map[string]struct {
		deliver  func(ctx context.Context, svc *workerService, workerID, projectID, runID, taskID string)
		run      domain.RunStateName
		task     domain.WorkerTaskStatus
		runError string
	}{
		"WRK-189 a late result is stored and finalized by the sweep": {
			deliver: func(ctx context.Context, svc *workerService, workerID, projectID, runID, taskID string) {
				require.NoError(t, svc.handleTaskResult(ctx, workerID, projectID, assignedTaskResult(runID, taskID, "success")))
			},
			run:  domain.RunStateCompleted,
			task: domain.WorkerTaskStatusCompleted,
		},
		"WRK-189 a reconnecting worker's failed task is stored and finalized by the sweep": {
			deliver: func(ctx context.Context, svc *workerService, workerID, projectID, runID, taskID string) {
				svc.reconcileInFlightTasks(ctx, workerID, projectID, []*workerv1.InFlightTask{
					{RunId: runID, AssignmentId: taskID, Attempt: 1, Status: "abandoned", ErrorMessage: "worker restarted"},
				})
			},
			run:      domain.RunStateFailed,
			task:     domain.WorkerTaskStatusFailed,
			runError: "worker restarted",
		},
	} {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			env := cleanIntegrationEnv(t, ctx)
			q := store.New(env.DB.Pool)
			projectID, workerID, runID, taskID := seedRunWithTask(t, ctx, q, env)
			svc := fallbackService(q)
			svc.runFinalizer = &atomic.Value{}

			tc.deliver(ctx, svc, workerID, projectID, runID, taskID)

			run, err := q.GetRun(ctx, runID)
			require.NoError(t, err)
			require.Equal(t, domain.RunStateRunning, run.Status, "only the executor moves a run")
			task, err := q.GetWorkerTask(ctx, taskID)
			require.NoError(t, err)
			require.Equal(t, domain.WorkerTaskStatusResultReceived, task.Status)

			finalizer := &storeRunFinalizer{q: q}
			RecoverLateResults(ctx, q, func() WorkerRunResultFinalizer { return finalizer }, time.Now().Add(time.Second))

			run, err = q.GetRun(ctx, runID)
			require.NoError(t, err)
			assert.Equal(t, tc.run, run.Status)
			assert.Equal(t, tc.runError, run.Error)
			task, err = q.GetWorkerTask(ctx, taskID)
			require.NoError(t, err)
			assert.Equal(t, tc.task, task.Status)
		})
	}
}

func TestIntegration_AnAnswerToAnAbortedTaskOfAnEndedRun(t *testing.T) {
	for _, state := range []domain.RunStateName{domain.RunStateCanceled, domain.RunStateCompleted} {
		t.Run("WRK-193 the finalizer takes the answer once the run is "+string(state), func(t *testing.T) {
			ctx := context.Background()
			env := cleanIntegrationEnv(t, ctx)
			q := store.New(env.DB.Pool)
			projectID, workerID, runID, taskID := seedRunWithTask(t, ctx, q, env)
			require.NoError(t, q.UpdateWorkerTaskStatus(ctx, taskID, domain.WorkerTaskStatusFailed))
			require.NoError(t, q.UpdateRunStatus(ctx, runID, domain.RunStateRunning, state, map[string]any{"finished_at": time.Now()}))
			finalizer := &recordingRunFinalizer{}
			svc := fallbackServiceWithFinalizer(q, finalizer)

			require.NoError(t, svc.handleTaskResult(ctx, workerID, projectID, assignedTaskResult(runID, taskID, "success")))

			require.Len(t, finalizer.calls, 1)
			assert.Equal(t, runID, finalizer.calls[0].runID)
			task, err := q.GetWorkerTask(ctx, taskID)
			require.NoError(t, err)
			assert.Equal(t, domain.WorkerTaskStatusCompleted, task.Status, "the task is closed with its answer")
		})
	}
}

// An acknowledgement and the end of its task can cross on their way to the row.
func TestIntegration_HandleAck_LeavesATaskThatMovedOn(t *testing.T) {
	t.Run("WRK-187 an acknowledgement racing the end of its task does not reopen it", func(t *testing.T) {
		ctx := context.Background()
		env := cleanIntegrationEnv(t, ctx)
		q := store.New(env.DB.Pool)
		projectID, workerID, runID, taskID := seedRunWithTask(t, ctx, q, env)
		svc := fallbackService(q)

		tx, err := env.DB.Pool.Begin(ctx)
		require.NoError(t, err)
		defer func() { _ = tx.Rollback(ctx) }()
		_, err = tx.Exec(ctx, `UPDATE worker_tasks SET status = 'failed' WHERE id = $1`, taskID)
		require.NoError(t, err)

		wg := tasks.New(t)
		defer wg.Wait()
		wg.Go(func() {
			assert.NoError(t, svc.handleAck(ctx, workerID, projectID, &workerv1.Acknowledged{Id: runID}))
		})
		require.Eventually(t, func() bool {
			var waiting bool
			err := env.DB.Pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM pg_stat_activity
				WHERE datname = current_database() AND wait_event_type = 'Lock')`).Scan(&waiting)
			return err == nil && waiting
		}, 10*time.Second, 10*time.Millisecond, "the acknowledgement did not reach the locked row")
		require.NoError(t, tx.Commit(ctx))
		wg.Wait()

		task, err := q.GetWorkerTask(ctx, taskID)
		require.NoError(t, err)
		assert.Equal(t, domain.WorkerTaskStatusFailed, task.Status)
		assert.Nil(t, task.AcceptedAt)
	})
}

// TestIntegration_HandleTaskResult_Fallback_FailedUpdatesWorkerTask_WRK079 asserts the
// failure variant of the fallback path transitions the worker_tasks row to
// "failed".
func TestIntegration_HandleTaskResult_Fallback_FailedUpdatesWorkerTask_WRK079(t *testing.T) {
	ctx := context.Background()
	env := cleanIntegrationEnv(t, ctx)

	q := store.New(env.DB.Pool)
	projectID, workerID, runID, taskID := seedRunWithTask(t, ctx, q, env)
	svc := fallbackService(q)

	tr := assignedTaskResult(runID, taskID, "failed")
	tr.ErrorMessage = "boom"
	require.NoError(t,

		svc.handleTaskResult(ctx, workerID,
			projectID,
			tr))

	got, err := q.GetWorkerTask(ctx, taskID)
	require.NoError(t,

		err)
	require.Equal(t,
		domain.
			WorkerTaskStatusFailed,

		got.Status,
	)
}

// TestIntegration_HandleTaskResult_Fallback_ProjectMismatchRejects guards the
// adversarial path: a worker authenticated to a different project must NOT
// touch the run or worker_tasks row.
func TestIntegration_HandleTaskResult_Fallback_ProjectMismatchRejects(t *testing.T) {
	ctx := context.Background()
	env := cleanIntegrationEnv(t, ctx)

	q := store.New(env.DB.Pool)
	_, workerID, runID, taskID := seedRunWithTask(t, ctx, q, env)
	svc := fallbackService(q)

	// Use the WRONG project ID: simulates a stream authenticated to project B
	// trying to mark a run that belongs to project A.
	tr := assignedTaskResult(runID, taskID, "success")
	require.NoError(t,

		svc.handleTaskResult(ctx, workerID,
			testutil.ID("proj-impostor"),
			tr))

	got, err := q.GetWorkerTask(ctx, taskID)
	require.NoError(t,

		err)
	require.Equal(t,
		domain.
			WorkerTaskStatusAssigned,

		got.Status,
	)
}

// TestIntegration_HandleTaskResult_Fallback_OwnershipMismatchRejects guards
// against a worker reporting a result for a run it was never assigned. With
// no worker_tasks row matching (workerID, runID), the fallback must not
// touch the run row.
func TestIntegration_HandleTaskResult_Fallback_OwnershipMismatchRejects(t *testing.T) {
	ctx := context.Background()
	env := cleanIntegrationEnv(t, ctx)

	q := store.New(env.DB.Pool)
	projectID, _, runID, taskID := seedRunWithTask(t, ctx, q, env)
	svc := fallbackService(q)

	// A different worker, in the same project, reports a result it doesn't own.
	otherWorker := "other-worker-" + uuid.Must(uuid.NewV7()).String()
	require.NoError(t,

		q.RegisterWorker(ctx,
			&domain.Worker{
				ID:        otherWorker,
				ProjectID: projectID,
				QueueName: "default", Hostname: "h", Version: "1.0", Status: domain.WorkerStatusActive,
			}))

	tr := assignedTaskResult(runID, taskID, "success")
	require.NoError(t,

		svc.handleTaskResult(ctx, otherWorker,
			projectID,
			tr))

	// Original worker_task must remain assigned (not touched by the impostor).
	got, err := q.GetWorkerTask(ctx, taskID)
	require.NoError(t,

		err)
	require.Equal(t,
		domain.
			WorkerTaskStatusAssigned,

		got.Status,
	)
}

// TestIntegration_HandleTaskResult_Fallback_ClosedAssignmentRejects_WRK085 verifies
// that historical worker_tasks rows do not grant ownership after a disconnect
// requeue. A stale worker result must not complete a run now owned by another
// live assignment.
func TestIntegration_HandleTaskResult_Fallback_ClosedAssignmentRejects_WRK085(t *testing.T) {
	ctx := context.Background()
	env := cleanIntegrationEnv(t, ctx)

	q := store.New(env.DB.Pool)
	projectID, workerID, runID, taskID := seedRunWithTask(t, ctx, q, env)
	svc := fallbackService(q)
	require.NoError(t,

		q.UpdateWorkerTaskStatus(ctx, taskID,
			domain.WorkerTaskStatusFailed,
		))

	tr := assignedTaskResult(runID, taskID, "success")
	require.NoError(t,

		svc.handleTaskResult(ctx, workerID,
			projectID,
			tr))

	run, err := q.GetRun(ctx, runID)
	require.NoError(t,

		err)
	require.Equal(t,
		domain.
			RunStateRunning,

		run.Status)

	got, err := q.GetWorkerTask(ctx, taskID)
	require.NoError(t,

		err)
	require.Equal(t,
		domain.
			WorkerTaskStatusFailed,

		got.Status,
	)
}

// TestIntegration_HandleTaskResult_Fallback_IdempotentOnRepeat_WRK156 asserts that
// repeating the fallback path (e.g. a duplicate late result) does not produce
// inconsistent state.
func TestIntegration_HandleTaskResult_Fallback_IdempotentOnRepeat_WRK156(t *testing.T) {
	ctx := context.Background()
	env := cleanIntegrationEnv(t, ctx)

	q := store.New(env.DB.Pool)
	projectID, workerID, runID, taskID := seedRunWithTask(t, ctx, q, env)
	svc := fallbackService(q)

	tr := assignedTaskResult(runID, taskID, "success")
	require.NoError(t,

		svc.handleTaskResult(ctx, workerID,
			projectID,
			tr))
	require.NoError(t,

		svc.handleTaskResult(ctx, workerID,
			projectID,
			tr))

	// Second time: must remain "completed", no panic, no error.

	got, err := q.GetWorkerTask(ctx, taskID)
	require.NoError(t,

		err)
	require.Equal(t,
		domain.
			WorkerTaskStatusCompleted,

		got.
			Status)
}

func TestIntegration_HandleTaskResult_AnswerToAnEndedCall(t *testing.T) {
	ctx := context.Background()

	endedCall := func(t *testing.T) (q *store.Queries, projectID, workerID, runID, taskID string) {
		t.Helper()
		env := cleanIntegrationEnv(t, ctx)
		q = store.New(env.DB.Pool)
		projectID, workerID, runID, taskID = seedRunWithTask(t, ctx, q, env)
		require.NoError(t, q.UpdateWorkerTaskStatus(ctx, taskID, domain.WorkerTaskStatusFailed))
		return q, projectID, workerID, runID, taskID
	}

	t.Run("WRK-087 the answer of a canceled run reaches the finalizer", func(t *testing.T) {
		q, projectID, workerID, runID, taskID := endedCall(t)
		require.NoError(t, q.UpdateRunStatus(ctx, runID, domain.RunStateRunning, domain.RunStateCanceled, nil))
		finalizer := &recordingRunFinalizer{}

		require.NoError(t, fallbackServiceWithFinalizer(q, finalizer).
			handleTaskResult(ctx, workerID, projectID, assignedTaskResult(runID, taskID, "success")))

		require.Len(t, finalizer.calls, 1)
		task, err := q.GetWorkerTask(ctx, taskID)
		require.NoError(t, err)
		require.Equal(t, domain.WorkerTaskStatusCompleted, task.Status, "the task is closed with its answer")
		require.NotNil(t, task.Result)

		// A worker that reports the answer again on its next stream has no effect.
		require.NoError(t, fallbackServiceWithFinalizer(q, finalizer).
			handleTaskResult(ctx, workerID, projectID, assignedTaskResult(runID, taskID, "success")))
		require.Len(t, finalizer.calls, 1)
	})

	t.Run("another worker cannot answer it", func(t *testing.T) {
		q, projectID, _, runID, taskID := endedCall(t)
		require.NoError(t, q.UpdateRunStatus(ctx, runID, domain.RunStateRunning, domain.RunStateCanceled, nil))
		finalizer := &recordingRunFinalizer{}

		require.NoError(t, fallbackServiceWithFinalizer(q, finalizer).
			handleTaskResult(ctx, "worker-other", projectID, assignedTaskResult(runID, taskID, "success")))

		require.Empty(t, finalizer.calls)
	})

	t.Run("a closed task of an unfinished run is still refused", func(t *testing.T) {
		q, projectID, workerID, runID, taskID := endedCall(t)
		finalizer := &recordingRunFinalizer{}

		require.NoError(t, fallbackServiceWithFinalizer(q, finalizer).
			handleTaskResult(ctx, workerID, projectID, assignedTaskResult(runID, taskID, "success")))

		require.Empty(t, finalizer.calls)
	})
}

func TestIntegration_HandleTaskResult_Fallback_LeavesTheChainToStart(t *testing.T) {
	ctx := context.Background()
	env := cleanIntegrationEnv(t, ctx)
	q := store.New(env.DB.Pool)

	for status, configure := range map[string]func(*domain.Job){
		"success": func(j *domain.Job) { j.OnCompleteTriggerJob = "next" },
		"failed":  func(j *domain.Job) { j.OnFailureTriggerJob = "next" },
	} {
		t.Run("RUNS-266 a late "+status+" result records the chain with the run's end", func(t *testing.T) {
			projectID, workerID, runID, taskID := seedRunWithTask(t, ctx, q, env)
			run, err := q.GetRun(ctx, runID)
			require.NoError(t, err)
			job, err := q.GetJob(ctx, run.JobID)
			require.NoError(t, err)
			configure(job)
			require.NoError(t, q.UpdateJob(ctx, testutil.AccessProjectScope(job.ProjectID), job))

			require.NoError(t, fallbackService(q).handleTaskResult(ctx, workerID, projectID,
				assignedTaskResult(runID, taskID, status)))

			var recorded int
			require.NoError(t, env.DB.Pool.QueryRow(ctx,
				`SELECT count(*) FROM run_chains WHERE run_id = $1`, runID).Scan(&recorded))
			require.Equal(t, 1, recorded, "the end of the run left no chain to start")
		})
	}
}
