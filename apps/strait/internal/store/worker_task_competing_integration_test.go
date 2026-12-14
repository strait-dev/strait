//go:build integration

package store_test

import (
	"context"
	"testing"
	"time"

	"github.com/samber/lo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil/tasks"
)

func TestClaimRecoverableWorkerTaskResults_CompetingNodes(t *testing.T) {
	ctx := context.Background()

	// handedOff seeds n tasks whose results reached the stream boundary and were
	// never finalized, older than the recovery cutoff.
	handedOff := func(t *testing.T, n int) (*store.Queries, []string) {
		t.Helper()
		env := mustEnv(t, ctx)
		q := store.New(env.DB.Pool)
		ids := make([]string, n)
		for i := range n {
			projectID, workerID, runID, taskID := seedWorkerTaskForBinding(t, ctx, q, 1)
			marked, err := q.RecordWorkerAnswer(ctx, store.WorkerAnswer{
				TaskID: taskID, WorkerID: workerID, ProjectID: projectID, RunID: runID, Attempt: 1,
				Status: "success", Output: []byte(`{"ok":true}`), DurationMS: 7,
			})
			require.NoError(t, err)
			require.True(t, marked.Stored)
			ids[i] = taskID
		}
		_, err := env.DB.Pool.Exec(ctx, `UPDATE worker_tasks SET result_received_at = NOW() - INTERVAL '10 minutes'`)
		require.NoError(t, err)
		return q, ids
	}
	cutoff := func() time.Time { return time.Now().Add(-5 * time.Minute) }

	t.Run("EVT-132 nodes that claim at once finalize every task once", func(t *testing.T) {
		q, all := handedOff(t, 60)
		var (
			wg        = tasks.New(t)
			finalized sends
		)
		for range 4 {
			wg.Go(func() {
				idle := 0
				for idle < 3 {
					got, err := q.ClaimRecoverableWorkerTaskResults(ctx, cutoff(), 7)
					if err != nil {
						t.Errorf("unexpected error: %v", err)
						return
					}
					if len(got) == 0 {
						idle++
						continue
					}
					idle = 0
					for _, task := range got {
						assert.Equal(t, domain.WorkerTaskStatusFinalizing, task.Status)
						require.NoError(t, q.UpdateWorkerTaskStatus(ctx, task.ID, domain.WorkerTaskStatusCompleted))
						finalized.add(task.ID)
					}
				}
			})
		}
		wg.Wait()

		for _, id := range all {
			assert.Equal(t, 1, finalized.n[id], "a task was finalized %d times: %s", finalized.n[id], id)
		}
	})

	t.Run("EVT-132 a node that dies holding tasks leaves them to the next sweep after a reset", func(t *testing.T) {
		q, all := handedOff(t, 6)
		dead, err := q.ClaimRecoverableWorkerTaskResults(ctx, cutoff(), 6)
		require.NoError(t, err)
		require.Len(t, dead, 6)

		again, err := q.ClaimRecoverableWorkerTaskResults(ctx, cutoff(), 6)
		require.NoError(t, err)
		assert.Empty(t, again, "tasks held by a live claim were claimed again")

		for _, task := range dead {
			require.NoError(t, q.ResetWorkerTaskFinalizingToResultReceived(ctx, task.ID))
		}
		next, err := q.ClaimRecoverableWorkerTaskResults(ctx, cutoff(), 6)
		require.NoError(t, err)
		require.ElementsMatch(t, all, lo.Map(next, func(task domain.WorkerTask, _ int) string { return task.ID }))
	})

	t.Run("DUR-335 a claim whose client gave up leaves the task to a later claim after the lease", func(t *testing.T) {
		q, all := handedOff(t, 3)
		lost, err := q.ClaimRecoverableWorkerTaskResults(ctx, cutoff(), 3)
		require.NoError(t, err)
		require.Len(t, lost, 3, "the claim committed but its client never saw the rows")

		fresh, err := q.ClaimRecoverableWorkerTaskResults(ctx, cutoff(), 3)
		require.NoError(t, err)
		assert.Empty(t, fresh, "DUR-335 a claim inside its lease was taken again")

		_, err = testDB.Pool.Exec(ctx,
			`UPDATE worker_tasks SET finalizing_at = now() - interval '1 hour' WHERE id = $1`, all[0])
		require.NoError(t, err)
		again, err := q.ClaimRecoverableWorkerTaskResults(ctx, cutoff(), 3)
		require.NoError(t, err)
		require.Len(t, again, 1, "DUR-335 a task finalizing past its lease stayed stranded")
		assert.Equal(t, all[0], again[0].ID)
		assert.Equal(t, domain.WorkerTaskStatusFinalizing, again[0].Status)

		var finalizingAt time.Time
		require.NoError(t, testDB.Pool.QueryRow(ctx,
			`SELECT finalizing_at FROM worker_tasks WHERE id = $1`, all[0]).Scan(&finalizingAt))
		assert.WithinDuration(t, time.Now(), finalizingAt, time.Minute, "the new claim starts a new lease")
	})

	t.Run("DUR-335 a task finalizing with no lease time is as old as its result", func(t *testing.T) {
		q, all := handedOff(t, 1)
		_, err := testDB.Pool.Exec(ctx, `UPDATE worker_tasks SET status = 'finalizing', finalizing_at = NULL WHERE id = $1`, all[0])
		require.NoError(t, err)
		got, err := q.ClaimRecoverableWorkerTaskResults(ctx, cutoff(), 1)
		require.NoError(t, err)
		require.Len(t, got, 1)
	})

	t.Run("EVT-132 a claim waits for a task being finalized and leaves it alone", func(t *testing.T) {
		q, all := handedOff(t, 3)
		tx, err := testDB.Pool.Begin(ctx)
		require.NoError(t, err)
		t.Cleanup(func() { _ = tx.Rollback(ctx) })
		_, err = tx.Exec(ctx, `UPDATE worker_tasks SET status = 'completed', finished_at = now() WHERE id = $1`, all[1])
		require.NoError(t, err)

		type result struct {
			ids []string
			err error
		}
		done := make(chan result, 1)
		go func() {
			got, err := q.ClaimRecoverableWorkerTaskResults(ctx, cutoff(), 3)
			done <- result{ids: lo.Map(got, func(task domain.WorkerTask, _ int) string { return task.ID }), err: err}
		}()
		select {
		case <-done:
			t.Fatal("the claim did not wait for the lock on a task another statement is finalizing")
		case <-time.After(300 * time.Millisecond):
		}
		require.NoError(t, tx.Commit(ctx))

		select {
		case r := <-done:
			require.NoError(t, r.err)
			assert.ElementsMatch(t, []string{all[0], all[2]}, r.ids)
		case <-time.After(10 * time.Second):
			t.Fatal("the claim stayed blocked after the lock was released")
		}
	})
}
