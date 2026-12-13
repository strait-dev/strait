//go:build integration

package store_test

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
)

func TestRecordLateWorkerAnswer(t *testing.T) {
	ctx := context.Background()
	env := mustEnv(t, ctx)
	q := store.New(env.DB.Pool)

	// given is an answer to a call that was ended without one, with its run.
	given := func(t *testing.T, run domain.RunStateName) store.WorkerAnswer {
		t.Helper()
		projectID, workerID, runID, taskID := seedWorkerTaskForBinding(t, ctx, q, 1)
		require.NoError(t, q.UpdateWorkerTaskStatus(ctx, taskID, domain.WorkerTaskStatusFailed))
		if run != domain.RunStateRunning {
			_, err := env.DB.Pool.Exec(ctx, `UPDATE runs SET state = $2, finished_at = now(),
				failure_reason = CASE WHEN $2 = 'dead_letter' THEN 'job_error' END WHERE id = $1`, runID, string(run))
			require.NoError(t, err)
		}
		return store.WorkerAnswer{
			TaskID: taskID, WorkerID: workerID, ProjectID: projectID, RunID: runID, Attempt: 1, Claim: seededClaim,
			Status: "success", Output: []byte(`{"late":true}`), DurationMS: 42,
		}
	}

	for _, state := range []domain.RunStateName{domain.RunStateCanceled, domain.RunStateTimedOut, domain.RunStateDeadLetter, domain.RunStateCompleted} {
		t.Run("WRK-087 the answer to an ended call of a run that is "+string(state)+" is recorded once", func(t *testing.T) {
			answer := given(t, state)

			task, recorded, err := q.RecordLateWorkerAnswer(ctx, answer)
			require.NoError(t, err)
			require.True(t, recorded)
			assert.Equal(t, answer.TaskID, task.ID)
			assert.Equal(t, answer.Attempt, task.Attempt)
			assert.EqualValues(t, seededClaim, task.Claim())

			_, again, err := q.RecordLateWorkerAnswer(ctx, answer)
			require.NoError(t, err)
			assert.False(t, again)

			claimed, err := q.ClaimRecoverableWorkerTaskResults(ctx, time.Now().Add(time.Minute), 10)
			require.NoError(t, err)
			require.Len(t, claimed, 1)
			assert.Equal(t, answer.TaskID, claimed[0].ID)
			require.NotNil(t, claimed[0].Result)
			assert.JSONEq(t, `{"late":true}`, string(claimed[0].Result.Output))
			assert.EqualValues(t, 42, claimed[0].Result.DurationMS)
			require.NoError(t, q.UpdateWorkerTaskStatus(ctx, answer.TaskID, domain.WorkerTaskStatusCompleted))
		})
	}

	for name, change := range map[string]func(*store.WorkerAnswer){
		"of another worker":                func(a *store.WorkerAnswer) { a.WorkerID = "worker-other" },
		"of another project":               func(a *store.WorkerAnswer) { a.ProjectID = testutil.ID("project-other") },
		"to another call":                  func(a *store.WorkerAnswer) { a.TaskID = uuid.Must(uuid.NewV7()).String() },
		"to another run":                   func(a *store.WorkerAnswer) { a.RunID = uuid.Must(uuid.NewV7()).String() },
		"to another attempt":               func(a *store.WorkerAnswer) { a.Attempt = 2 },
		"with no attempt":                  func(a *store.WorkerAnswer) { a.Attempt = 0 },
		"with another claim":               func(a *store.WorkerAnswer) { a.Claim = seededClaim - 1 },
		"at a gateway the worker has left": func(a *store.WorkerAnswer) { a.GatewayID = "g-left" },
	} {
		t.Run("WRK-087 an answer "+name+" is not recorded", func(t *testing.T) {
			answer := given(t, domain.RunStateCanceled)
			taskID := answer.TaskID
			change(&answer)
			_, recorded, err := q.RecordLateWorkerAnswer(ctx, answer)
			require.NoError(t, err)
			assert.False(t, recorded)
			stored, err := q.GetWorkerTask(ctx, taskID)
			require.NoError(t, err)
			assert.Equal(t, domain.WorkerTaskStatusFailed, stored.Status)
		})
	}

	t.Run("WRK-087 a run that goes on keeps no late answer", func(t *testing.T) {
		_, recorded, err := q.RecordLateWorkerAnswer(ctx, given(t, domain.RunStateRunning))
		require.NoError(t, err)
		assert.False(t, recorded)
	})

	t.Run("WRK-087 a call that was answered keeps its answer", func(t *testing.T) {
		projectID, workerID, runID, taskID := seedWorkerTaskForBinding(t, ctx, q, 1)
		answer := store.WorkerAnswer{TaskID: taskID, WorkerID: workerID, ProjectID: projectID, RunID: runID, Attempt: 1, Status: "failed", Error: "first"}
		receipt, err := q.RecordWorkerAnswer(ctx, answer)
		require.NoError(t, err)
		require.True(t, receipt.Stored)
		require.NoError(t, q.UpdateRunStatus(ctx, runID, domain.RunStateRunning, domain.RunStateCanceled, nil))
		require.NoError(t, q.UpdateWorkerTaskStatus(ctx, taskID, domain.WorkerTaskStatusFailed))
		answer.Error = "second"
		_, recorded, err := q.RecordLateWorkerAnswer(ctx, answer)
		require.NoError(t, err)
		assert.False(t, recorded)
	})
}
