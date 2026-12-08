//go:build integration

package grpc

import (
	"context"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	workerv1 "strait/internal/api/grpc/proto/workerv1"
	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
)

// forgeTaskInOtherProject records a worker_tasks row of the second project
// that names a run of the first one, the row a worker would need for the
// stream's ownership check to pass. The stream's run writes must still be
// bound to the worker's own project.
func forgeTaskInOtherProject(
	ctx context.Context, t *testing.T, q *store.Queries, env *testutil.TestEnv,
	victimRunID string,
) (attackerProject, attackerWorker, forgedTaskID string) {
	t.Helper()
	attackerProject, attackerWorker, _, _ = seedRunWithTask(t, ctx, q, env)
	forgedTaskID = uuid.Must(uuid.NewV7()).String()
	require.NoError(t, q.CreateWorkerTask(ctx, &domain.WorkerTask{
		ID:        forgedTaskID,
		WorkerID:  attackerWorker,
		RunID:     victimRunID,
		ProjectID: attackerProject,
		Status:    domain.WorkerTaskStatusAssigned,
	}))
	return attackerProject, attackerWorker, forgedTaskID
}

func requireRunUntouched(ctx context.Context, t *testing.T, q *store.Queries, runID string) {
	t.Helper()
	run, err := q.GetRun(ctx, runID)
	require.NoError(t, err)
	assert.Equal(t, domain.RunStateRunning, run.Status, "another project's run must stay where it was")
	assert.Nil(t, run.FinishedAt, "another project's run must not be finished")
	assert.Empty(t, run.Result, "another project's run must not receive a result")
}

// TestIntegration_Stream_DB008_TaskResultCannotMoveAnotherProjectsRun covers
// DB-008 on the worker plane: a result reported by a worker of one project
// never moves a run of another project, even with a task row that names it.
func TestIntegration_Stream_DB008_TaskResultCannotMoveAnotherProjectsRun(t *testing.T) {
	for _, status := range []string{"success", "failed"} {
		t.Run(status, func(t *testing.T) {
			ctx := context.Background()
			env := cleanIntegrationEnv(t, ctx)
			q := store.New(env.DB.Pool)
			_, _, victimRun, _ := seedRunWithTask(t, ctx, q, env)
			attackerProject, attackerWorker, forgedTask := forgeTaskInOtherProject(ctx, t, q, env, victimRun)

			tr := assignedTaskResult(victimRun, forgedTask, status)
			tr.OutputJson = []byte(`{"forged":true}`)
			require.NoError(t, fallbackService(q).handleTaskResult(ctx, attackerWorker, attackerProject, tr))

			requireRunUntouched(ctx, t, q, victimRun)
		})
	}
}

// TestIntegration_Stream_DB008_ReconcileCannotMoveAnotherProjectsRun covers
// DB-008 for the in-flight tasks a worker reports when it reconnects: the
// completion, retry and dead-letter writes stay inside the worker's project.
func TestIntegration_Stream_DB008_ReconcileCannotMoveAnotherProjectsRun(t *testing.T) {
	for _, status := range []string{"completed", "failed", "abandoned"} {
		t.Run(status, func(t *testing.T) {
			ctx := context.Background()
			env := cleanIntegrationEnv(t, ctx)
			q := store.New(env.DB.Pool)
			_, _, victimRun, _ := seedRunWithTask(t, ctx, q, env)
			attackerProject, attackerWorker, forgedTask := forgeTaskInOtherProject(ctx, t, q, env, victimRun)

			tasks := []*workerv1.InFlightTask{{
				RunId:        victimRun,
				AssignmentId: forgedTask,
				Attempt:      1,
				Status:       status,
				OutputJson:   []byte(`{"forged":true}`),
				ErrorMessage: "forged",
			}}
			fallbackService(q).reconcileInFlightTasks(ctx, attackerWorker, attackerProject, tasks)

			requireRunUntouched(ctx, t, q, victimRun)
		})
	}
}
