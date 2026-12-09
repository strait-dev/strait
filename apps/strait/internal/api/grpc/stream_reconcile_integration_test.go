//go:build integration

package grpc

import (
	"context"
	"encoding/json"
	"sync/atomic"
	"testing"

	workerv1 "strait/internal/api/grpc/proto/workerv1"
	"strait/internal/deadletter"
	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

// TestIntegration_Reconcile_CompletedUpdatesWorkerTask_WRK141 asserts that
// reconcileInFlightTasks transitions the worker_tasks row to "completed"
// in addition to the run row — regression for the same-class bug as the
// fallback path.
func TestIntegration_Reconcile_CompletedUpdatesWorkerTask_WRK141(t *testing.T) {
	ctx := context.Background()
	env := cleanIntegrationEnv(t, ctx)

	q := store.New(env.DB.Pool)
	projectID, workerID, runID, taskID := seedRunWithTask(t, ctx, q, env)
	svc := fallbackService(q)

	tasks := []*workerv1.InFlightTask{{RunId: runID, AssignmentId: taskID, Attempt: 1, Status: "completed", OutputJson: []byte(`{"recovered":true}`)}}
	svc.reconcileInFlightTasks(ctx, workerID, projectID, tasks)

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
	require.Equal(t,
		domain.
			RunStateCompleted,

		run.Status)

	var result map[string]bool
	require.NoError(t,

		json.Unmarshal(run.
			Result, &result))
	require.True(t, result["recovered"])
}

// TestIntegration_Reconcile_FailedUpdatesWorkerTask_WRK103 asserts the failed/abandoned
// branch transitions the worker_tasks row to "failed" so it doesn't linger in
// "assigned" after the run is requeued or dead-lettered.
func TestIntegration_Reconcile_FailedUpdatesWorkerTask_WRK103(t *testing.T) {
	ctx := context.Background()
	env := cleanIntegrationEnv(t, ctx)

	q := store.New(env.DB.Pool)
	projectID, workerID, runID, taskID := seedRunWithTask(t, ctx, q, env)
	svc := fallbackService(q)

	tasks := []*workerv1.InFlightTask{{RunId: runID, AssignmentId: taskID, Attempt: 1, Status: "failed", ErrorMessage: "boom"}}
	svc.reconcileInFlightTasks(ctx, workerID, projectID, tasks)

	got, err := q.GetWorkerTask(ctx, taskID)
	require.NoError(t,

		err)
	require.Equal(t,
		domain.
			WorkerTaskStatusFailed,

		got.Status,
	)
}

func TestIntegration_Reconcile_CompletedUsesRunFinalizer_WRK102(t *testing.T) {
	ctx := context.Background()
	env := cleanIntegrationEnv(t, ctx)

	q := store.New(env.DB.Pool)
	projectID, workerID, runID, taskID := seedRunWithTask(t, ctx, q, env)
	finalizer := &recordingRunFinalizer{}
	svc := fallbackServiceWithFinalizer(q, finalizer)

	tasks := []*workerv1.InFlightTask{{RunId: runID, AssignmentId: taskID, Attempt: 1, Status: "completed", OutputJson: []byte(`{"recovered":true}`)}}
	svc.reconcileInFlightTasks(ctx, workerID, projectID, tasks)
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

			string(call.output) != `{"recovered":true}`)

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

func TestIntegration_Reconcile_InvalidCompletedOutputRoutesFailure_WRK104(t *testing.T) {
	ctx := context.Background()
	env := cleanIntegrationEnv(t, ctx)

	q := store.New(env.DB.Pool)
	projectID, workerID, runID, taskID := seedRunWithTask(t, ctx, q, env)
	finalizer := &recordingRunFinalizer{}
	svc := fallbackServiceWithFinalizer(q, finalizer)

	tasks := []*workerv1.InFlightTask{{RunId: runID, AssignmentId: taskID, Attempt: 1, Status: "completed", OutputJson: []byte(`{"recovered":`)}}
	svc.reconcileInFlightTasks(ctx, workerID, projectID, tasks)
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

			call.errorMessage != invalidWorkerOutputError || call.
			output != nil)

	task, err := q.GetWorkerTask(ctx, taskID)
	require.NoError(t,

		err)
	require.Equal(t,
		domain.
			WorkerTaskStatusFailed,

		task.Status,
	)
}

func TestIntegration_Reconcile_FailedUsesRunFinalizer(t *testing.T) {
	ctx := context.Background()
	env := cleanIntegrationEnv(t, ctx)

	q := store.New(env.DB.Pool)
	projectID, workerID, runID, taskID := seedRunWithTask(t, ctx, q, env)
	finalizer := &recordingRunFinalizer{}
	svc := fallbackServiceWithFinalizer(q, finalizer)

	tasks := []*workerv1.InFlightTask{{RunId: runID, AssignmentId: taskID, Attempt: 1, Status: "failed", ErrorMessage: "boom"}}
	svc.reconcileInFlightTasks(ctx, workerID, projectID, tasks)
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

			call.errorMessage != "boom")

	task, err := q.GetWorkerTask(ctx, taskID)
	require.NoError(t,

		err)
	require.Equal(t,
		domain.
			WorkerTaskStatusFailed,

		task.Status,
	)

	run, err := q.GetRun(ctx, runID)
	require.NoError(t,

		err)
	require.Equal(t,
		domain.
			RunStateRunning,

		run.Status)
}

// TestIntegration_Reconcile_OwnershipMismatchSkips_WRK105 guards the adversarial path:
// a worker reporting an in-flight run it doesn't own (no matching worker_tasks
// row) must NOT touch either the run or any worker_tasks row.
func TestIntegration_Reconcile_OwnershipMismatchSkips_WRK105(t *testing.T) {
	ctx := context.Background()
	env := cleanIntegrationEnv(t, ctx)

	q := store.New(env.DB.Pool)
	projectID, _, runID, taskID := seedRunWithTask(t, ctx, q, env)
	svc := fallbackService(q)

	tasks := []*workerv1.InFlightTask{{RunId: runID, AssignmentId: taskID, Attempt: 1, Status: "completed"}}
	// Use a worker ID that has no worker_tasks row for runID.
	svc.reconcileInFlightTasks(ctx, "impostor-worker", projectID, tasks)

	got, err := q.GetWorkerTask(ctx, taskID)
	require.NoError(t,

		err)
	require.Equal(t,
		domain.
			WorkerTaskStatusAssigned,

		got.Status,
	)

	run, err := q.GetRun(ctx, runID)
	require.NoError(t,

		err)
	require.Equal(t,
		domain.
			RunStateRunning,

		run.Status)
}

func TestIntegration_Reconcile_StaleAssignmentReplaySkipsCurrentTask(t *testing.T) {
	ctx := context.Background()
	env := cleanIntegrationEnv(t, ctx)

	q := store.New(env.DB.Pool)
	projectID, workerID, runID, staleTaskID := seedRunWithTask(t, ctx, q, env)
	require.NoError(t,

		q.UpdateWorkerTaskStatus(ctx, staleTaskID,
			domain.
				WorkerTaskStatusFailed))

	var currentTaskID = testutil.ID("task-current-assignment")
	require.NoError(t,

		q.CreateWorkerTask(
			ctx, &domain.WorkerTask{ID: currentTaskID,
				WorkerID: workerID, ProjectID: projectID,
				RunID: runID, Attempt: 2, Status: domain.WorkerTaskStatusAssigned,
			}))

	svc := fallbackService(q)

	tasks := []*workerv1.InFlightTask{{
		RunId:        runID,
		AssignmentId: staleTaskID,
		Attempt:      1,
		Status:       "completed",
		OutputJson:   []byte(`{"stale":true}`),
	}}
	svc.reconcileInFlightTasks(ctx, workerID, projectID, tasks)

	current, err := q.GetWorkerTask(ctx, currentTaskID)
	require.NoError(t,

		err)
	require.Equal(t,
		domain.
			WorkerTaskStatusAssigned,

		current.
			Status)

	run, err := q.GetRun(ctx, runID)
	require.NoError(t,

		err)
	require.Equal(t,
		domain.
			RunStateRunning,

		run.Status)
}

// TestIntegration_Reconcile_UnknownStatusIgnored asserts that a malformed
// status string ("zombie") is logged and skipped — never producing a panic
// or a partial state transition.
func TestIntegration_Reconcile_UnknownStatusIgnored(t *testing.T) {
	ctx := context.Background()
	env := cleanIntegrationEnv(t, ctx)

	q := store.New(env.DB.Pool)
	projectID, workerID, runID, taskID := seedRunWithTask(t, ctx, q, env)
	svc := fallbackService(q)

	tasks := []*workerv1.InFlightTask{{RunId: runID, AssignmentId: taskID, Attempt: 1, Status: "zombie"}}
	svc.reconcileInFlightTasks(ctx, workerID, projectID, tasks)

	got, err := q.GetWorkerTask(ctx, taskID)
	require.NoError(t,

		err)
	require.Equal(t,
		domain.
			WorkerTaskStatusAssigned,

		got.Status,
	)
}

// TestIntegration_Reconcile_NilAndEmptyEntries asserts the loop tolerates
// nil entries and empty RunId values without panicking or affecting state.
func TestIntegration_Reconcile_NilAndEmptyEntries(t *testing.T) {
	ctx := context.Background()
	env := cleanIntegrationEnv(t, ctx)

	q := store.New(env.DB.Pool)
	projectID, workerID, _, taskID := seedRunWithTask(t, ctx, q, env)
	svc := fallbackService(q)

	tasks := []*workerv1.InFlightTask{
		nil,
		{RunId: "", Status: "completed"},
	}
	svc.reconcileInFlightTasks(ctx, workerID, projectID, tasks)

	got, err := q.GetWorkerTask(ctx, taskID)
	require.NoError(t,

		err)
	require.Equal(t,
		domain.
			WorkerTaskStatusAssigned,

		got.Status,
	)
}

// countingDLQStore counts the calls the dead-letter cap makes to its store, so that a test can
// tell a move that makes its own room from a pre-masking one.
type countingDLQStore struct {
	*store.Queries
	calls atomic.Int32
}

func (s *countingDLQStore) DLQDepth(ctx context.Context, projectID, jobID string) (int, error) {
	s.calls.Add(1)
	return s.Queries.DLQDepth(ctx, projectID, jobID)
}

func (s *countingDLQStore) DLQDepthByProject(ctx context.Context, projectID string) (int, error) {
	s.calls.Add(1)
	return s.Queries.DLQDepthByProject(ctx, projectID)
}

func (s *countingDLQStore) MaskOldestDLQRow(ctx context.Context, projectID, jobID string) (string, error) {
	s.calls.Add(1)
	return s.Queries.MaskOldestDLQRow(ctx, projectID, jobID)
}

func (s *countingDLQStore) DLQDepths(ctx context.Context, scopes []domain.DLQScope) (domain.DLQCounts, error) {
	s.calls.Add(1)
	return s.Queries.DLQDepths(ctx, scopes)
}

// seedDeadLetters adds n visible dead letters to the job of run, oldest first.
func seedDeadLetters(t *testing.T, ctx context.Context, env *testutil.TestEnv, q *store.Queries, runID string, n int) {
	t.Helper()
	run, err := q.GetRun(ctx, runID)
	require.NoError(t, err)
	job, err := q.GetJob(ctx, run.JobID)
	require.NoError(t, err)
	// With no attempt left, a failed report ends the run instead of requeueing it.
	_, err = env.DB.Pool.Exec(ctx, `UPDATE runs SET max_attempts = 1 WHERE id = $1`, runID)
	require.NoError(t, err)
	for i := range n {
		id := uuid.Must(uuid.NewV7()).String()
		dead := domain.RunStateDeadLetter
		letter := testutil.BuildRun(job, &testutil.RunOpts{ID: &id, Status: &dead})
		letter.FailureReason = domain.FailureReasonJobError
		require.NoError(t, q.CreateRun(ctx, letter))
		_, err := env.DB.Pool.Exec(ctx, `UPDATE runs SET finished_at = now() - make_interval(hours => 1, mins => $1) WHERE id = $2`,
			n-i, id)
		require.NoError(t, err)
	}
}

func visibleDeadLetters(t *testing.T, ctx context.Context, env *testutil.TestEnv, jobID string) int {
	t.Helper()
	var n int
	require.NoError(t, env.DB.Pool.QueryRow(ctx,
		`SELECT count(*) FROM runs WHERE definition_id = $1 AND state = 'dead_letter' AND visible_until IS NULL`,
		jobID).Scan(&n))
	return n
}

func TestIntegration_Reconcile_DeadLetterCap(t *testing.T) {
	ctx := context.Background()

	t.Run("RUNS-142 drop_oldest makes the room in the move that dead-letters the run", func(t *testing.T) {
		env := cleanIntegrationEnv(t, ctx)
		q := store.New(env.DB.Pool)
		projectID, workerID, runID, taskID := seedRunWithTask(t, ctx, q, env)
		seedDeadLetters(t, ctx, env, q, runID, 2)
		counting := &countingDLQStore{Queries: q}
		svc := fallbackService(q)
		svc.deadLetterCap = deadletter.NewCap(counting, deadletter.Limits{MaxPerJob: 2, Policy: deadletter.DropOldest}, nil)

		svc.reconcileInFlightTasks(ctx, workerID, projectID, []*workerv1.InFlightTask{
			{RunId: runID, AssignmentId: taskID, Attempt: 1, Status: "failed", ErrorMessage: "boom"}})

		run, err := q.GetRun(ctx, runID)
		require.NoError(t, err)
		require.Equal(t, domain.RunStateDeadLetter, run.Status)
		require.Equal(t, 2, visibleDeadLetters(t, ctx, env, run.JobID))
		require.Zero(t, counting.calls.Load(), "the cap was asked before the move, so a stop in between would lose a letter")
	})

	t.Run("RUNS-142 reject ends the run failed with the overflow stated", func(t *testing.T) {
		env := cleanIntegrationEnv(t, ctx)
		q := store.New(env.DB.Pool)
		projectID, workerID, runID, taskID := seedRunWithTask(t, ctx, q, env)
		seedDeadLetters(t, ctx, env, q, runID, 2)
		svc := fallbackService(q)
		svc.deadLetterCap = deadletter.NewCap(q, deadletter.Limits{MaxPerJob: 2, Policy: deadletter.Reject}, nil)

		svc.reconcileInFlightTasks(ctx, workerID, projectID, []*workerv1.InFlightTask{
			{RunId: runID, AssignmentId: taskID, Attempt: 1, Status: "failed", ErrorMessage: "boom"}})

		run, err := q.GetRun(ctx, runID)
		require.NoError(t, err)
		require.Equal(t, domain.RunStateFailed, run.Status)
		require.Equal(t, 2, visibleDeadLetters(t, ctx, env, run.JobID))
	})

	t.Run("RUNS-142 without a cap the run is dead-lettered and nothing is hidden", func(t *testing.T) {
		env := cleanIntegrationEnv(t, ctx)
		q := store.New(env.DB.Pool)
		projectID, workerID, runID, taskID := seedRunWithTask(t, ctx, q, env)
		seedDeadLetters(t, ctx, env, q, runID, 2)
		svc := fallbackService(q)

		svc.reconcileInFlightTasks(ctx, workerID, projectID, []*workerv1.InFlightTask{
			{RunId: runID, AssignmentId: taskID, Attempt: 1, Status: "failed", ErrorMessage: "boom"}})

		run, err := q.GetRun(ctx, runID)
		require.NoError(t, err)
		require.Equal(t, domain.RunStateDeadLetter, run.Status)
		require.Equal(t, 3, visibleDeadLetters(t, ctx, env, run.JobID))
	})
}
