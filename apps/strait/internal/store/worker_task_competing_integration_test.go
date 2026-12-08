//go:build integration

package store_test

import (
	"context"
	"testing"
	"time"

	"strait/internal/domain"
	"strait/internal/store"

	"github.com/samber/lo"
	"github.com/sourcegraph/conc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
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
			marked, err := q.MarkWorkerTaskResultReceivedByAssignment(ctx, taskID, workerID, projectID, runID, 1, "success", "", []byte(`{"ok":true}`), 7)
			require.NoError(t, err)
			require.True(t, marked)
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
			wg        conc.WaitGroup
			finalized sends
		)
		for range 4 {
			wg.Go(func() {
				idle := 0
				for idle < 3 {
					got, err := q.ClaimRecoverableWorkerTaskResults(ctx, cutoff(), 7)
					if !assert.NoError(t, err) {
						return
					}
					if len(got) == 0 {
						idle++
						continue
					}
					idle = 0
					for _, task := range got {
						assert.Equal(t, domain.WorkerTaskStatusFinalizing, task.Status)
						assert.NoError(t, q.UpdateWorkerTaskStatus(ctx, task.ID, domain.WorkerTaskStatusCompleted))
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
