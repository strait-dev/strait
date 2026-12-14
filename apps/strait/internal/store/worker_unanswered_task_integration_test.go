//go:build integration

package store_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

// A dispatch that stops waiting closes the row of its call. An answer stored just before that has to stay
// where the sweep finds it, or it is lost when the finalizer of the process does not apply it.
func TestCloseUnansweredWorkerTask_WRK267(t *testing.T) {
	ctx := context.Background()
	env := mustEnv(t, ctx)
	q := store.New(env.DB.Pool)
	scope := func(t *testing.T, projectID string) store.ProjectScope {
		t.Helper()
		scope, err := store.NewProjectScope(projectID)
		require.NoError(t, err)
		return scope
	}
	status := func(t *testing.T, taskID string) (status string) {
		t.Helper()
		require.NoError(t, env.DB.Pool.QueryRow(ctx, `SELECT status FROM worker_tasks WHERE id = $1`, taskID).Scan(&status))
		return status
	}

	t.Run("a stored answer stays for the sweep", func(t *testing.T) {
		projectID, workerID, runID, taskID := seedWorkerTaskForBinding(t, ctx, q, 1)
		receipt, err := q.RecordWorkerAnswer(ctx, store.WorkerAnswer{
			TaskID: taskID, WorkerID: workerID, ProjectID: projectID, RunID: runID, Attempt: 1,
			Status: "success", Output: []byte(`{"ok":true}`), DurationMS: 7,
		})
		require.NoError(t, err)
		require.True(t, receipt.Stored)

		require.NoError(t, q.CloseUnansweredWorkerTask(ctx, scope(t, projectID), taskID))

		swept, err := q.ClaimRecoverableWorkerTaskResults(ctx, time.Now().Add(time.Minute), 10)
		require.NoError(t, err)
		assert.Len(t, swept, 1, "the sweep finds the answer")
	})

	t.Run("a call without an answer is closed, and only by its project", func(t *testing.T) {
		projectID, _, _, taskID := seedWorkerTaskForBinding(t, ctx, q, 1)
		require.NoError(t, q.CloseUnansweredWorkerTask(ctx, scope(t, "00000000-0000-7000-8000-00000000dead"), taskID))
		assert.Equal(t, string(domain.WorkerTaskStatusAssigned), status(t, taskID))
		require.NoError(t, q.CloseUnansweredWorkerTask(ctx, scope(t, projectID), taskID))
		assert.Equal(t, string(domain.WorkerTaskStatusFailed), status(t, taskID))
	})
}
