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

func TestIntegration_RecordWorkerAnswers(t *testing.T) {
	ctx := context.Background()
	env := mustEnv(t, ctx)
	q := store.New(env.DB.Pool)

	// tasksOfOneWorker returns the answers to n open tasks of one worker.
	tasksOfOneWorker := func(t *testing.T, n int) (store.ProjectScope, []store.WorkerAnswer) {
		t.Helper()
		projectID, workerID, runID, taskID := seedWorkerTaskForBinding(t, ctx, q, 1)
		answers := make([]store.WorkerAnswer, n)
		for i := range answers {
			if i > 0 {
				job := testutil.MustCreateJob(t, ctx, q, &testutil.JobOpts{ProjectID: &projectID})
				run := testutil.MustCreateRun(t, ctx, q, job, nil)
				runID, taskID = run.ID, uuid.Must(uuid.NewV7()).String()
				require.NoError(t, q.CreateWorkerTask(ctx, &domain.WorkerTask{
					ID: taskID, WorkerID: workerID, RunID: runID, ProjectID: projectID, Attempt: 1,
					Status: domain.WorkerTaskStatusAssigned, Call: &domain.WorkerCall{Claim: seededClaim},
				}))
			}
			answers[i] = store.WorkerAnswer{
				TaskID: taskID, WorkerID: workerID, ProjectID: projectID, RunID: runID, Attempt: 1, Claim: seededClaim,
				Status: "success", Output: []byte(`{"ok":true}`), DurationMS: int64(i),
			}
		}
		return scopedProject(projectID), answers
	}
	task := func(t *testing.T, id string) *domain.WorkerTask {
		t.Helper()
		got, err := q.GetWorkerTask(ctx, id)
		require.NoError(t, err)
		return got
	}

	t.Run("WRK-212 an answer the worker may not give is refused in a batch as it is alone", func(t *testing.T) {
		scope, answers := tasksOfOneWorker(t, 9)
		other := uuid.Must(uuid.NewV7()).String()
		for i, spoil := range []func(a *store.WorkerAnswer){
			func(a *store.WorkerAnswer) { a.TaskID = other },
			func(a *store.WorkerAnswer) { a.WorkerID = "worker-other" },
			func(a *store.WorkerAnswer) { a.ProjectID = testutil.ID("project-other") },
			func(a *store.WorkerAnswer) { a.RunID = other },
			func(a *store.WorkerAnswer) { a.Attempt = 2 },
			func(a *store.WorkerAnswer) { a.Attempt = 0 },
			func(a *store.WorkerAnswer) { a.Claim = seededClaim - 1 },
			func(a *store.WorkerAnswer) { a.GatewayID = "gateway-other" },
		} {
			original := answers[i].TaskID
			spoil(&answers[i])
			alone, err := q.RecordWorkerAnswer(ctx, answers[i])
			require.NoError(t, err)
			require.False(t, alone.Stored)
			t.Cleanup(func() { assert.Equal(t, domain.WorkerTaskStatusAssigned, task(t, original).Status) })
		}

		receipts, err := q.RecordWorkerAnswers(ctx, scope, answers)
		require.NoError(t, err)

		require.Len(t, receipts, 9)
		for i := range 8 {
			assert.False(t, receipts[i].Stored, "answer %d", i)
		}
		assert.True(t, receipts[8].Stored, "the good one of the batch counts")
	})

	t.Run("WRK-212 a batch stores what one answer alone stores, and the first of two to a task counts", func(t *testing.T) {
		scope, answers := tasksOfOneWorker(t, 3)
		answers[1].Status, answers[1].Error, answers[1].Output = "failed", "boom", nil
		answers[2].Output = []byte(`{not json`)
		answers[0].AckedFor = time.Second
		_, err := env.DB.Pool.Exec(ctx, `UPDATE worker_tasks SET engine_id = 'engine-1' WHERE id = $1`, answers[1].TaskID)
		require.NoError(t, err)
		again := answers[0]
		again.Status, again.Error = "failed", "sent twice"

		receipts, err := q.RecordWorkerAnswers(ctx, scope, append(answers, again))
		require.NoError(t, err)

		assert.Equal(t, []store.WorkerTaskReceipt{{Stored: true}, {Stored: true, EngineID: "engine-1"}, {Stored: true}, {}}, receipts)
		first, second, third := task(t, answers[0].TaskID), task(t, answers[1].TaskID), task(t, answers[2].TaskID)
		assert.Equal(t, domain.WorkerTaskStatusResultReceived, first.Status)
		assert.Equal(t, "success", first.Result.Status)
		assert.JSONEq(t, `{"ok":true}`, string(first.Result.Output))
		require.NotNil(t, first.AcceptedAt)
		assert.WithinDuration(t, first.Result.ReceivedAt.Add(-time.Second), *first.AcceptedAt, time.Millisecond)
		assert.Equal(t, "boom", second.Result.Error)
		assert.Equal(t, int64(1), second.Result.DurationMS)
		assert.Nil(t, second.AcceptedAt)
		assert.Empty(t, second.Result.Output)
		assert.Empty(t, third.Result.Output, "an output that is not JSON is not stored")

		receipts, err = q.RecordWorkerAnswers(ctx, scope, answers)
		require.NoError(t, err)
		assert.Equal(t, make([]store.WorkerTaskReceipt, 3), receipts, "an answered task takes no other answer")
	})

	t.Run("WRK-212 a locked task or a refused value stores nothing of its batch, and says which it was", func(t *testing.T) {
		scope, answers := tasksOfOneWorker(t, 2)
		tx, err := env.DB.Pool.Begin(ctx)
		require.NoError(t, err)
		defer func() { _ = tx.Rollback(ctx) }()
		_, err = tx.Exec(ctx, `SELECT 1 FROM worker_tasks WHERE id = $1 FOR UPDATE`, answers[1].TaskID)
		require.NoError(t, err)

		_, err = q.RecordWorkerAnswers(ctx, scope, answers)
		require.ErrorIs(t, err, store.ErrWorkerTaskLocked)
		require.NoError(t, tx.Rollback(ctx))

		refused := append([]store.WorkerAnswer(nil), answers...)
		refused[1].Error = "a\x00b"
		_, err = q.RecordWorkerAnswers(ctx, scope, refused)
		_, _, isRefusal := store.RefusalOf(err)
		require.True(t, isRefusal, "%v", err)
		assert.Equal(t, domain.WorkerTaskStatusAssigned, task(t, answers[0].TaskID).Status)
	})
}
