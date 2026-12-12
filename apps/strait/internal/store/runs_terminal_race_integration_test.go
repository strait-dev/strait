//go:build integration

package store_test

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/sourcegraph/conc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
)

func executingRun(t testing.TB, ctx context.Context, q *store.Queries, projectID string) *domain.JobRun {
	t.Helper()
	job := mustCreateJob(t, ctx, q, projectID)
	run := baseRun(job, newID())
	run.Status = domain.RunStateRunning
	require.NoError(t, q.CreateRun(ctx, run))
	return run
}

func TestRunsTerminalMoves(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)

	t.Run("RUNS-152 a result that arrives after the run was canceled is rejected and leaves the canceled run untouched", func(t *testing.T) {
		mustClean(t, ctx)
		run := executingRun(t, ctx, q, testutil.ID("project-runs-152"))

		require.NoError(t, q.UpdateRunStatus(ctx, run.ID, domain.RunStateRunning, domain.RunStateCanceled,
			map[string]any{"finished_at": time.Now(), "error": "canceled by user"}))

		err := q.UpdateRunStatus(ctx, run.ID, domain.RunStateRunning, domain.RunStateCompleted,
			map[string]any{"finished_at": time.Now(), "result": []byte(`{"late":true}`)})
		require.Error(t, err)
		require.ErrorIs(t, err, store.ErrRunConflict, "the late move is a conflict, got %v", err)

		got, err := q.GetRun(ctx, run.ID)
		require.NoError(t, err)
		assert.Equal(t, domain.RunStateCanceled, got.Status)
		assert.Equal(t, "canceled by user", got.Error)
		assert.Empty(t, got.Result, "the late result is not stored")
	})

	t.Run("RUNS-155 cancel and completion racing leave exactly one final state", func(t *testing.T) {
		mustClean(t, ctx)
		for round := range 10 {
			run := executingRun(t, ctx, q, testutil.ID("project-runs-155"))

			start := make(chan struct{})
			results := make(chan error, 2)
			var wg conc.WaitGroup
			wg.Go(func() {
				<-start
				results <- q.UpdateRunStatus(ctx, run.ID, domain.RunStateRunning, domain.RunStateCanceled,
					map[string]any{"finished_at": time.Now(), "error": "canceled by user"})
			})
			wg.Go(func() {
				<-start
				results <- q.UpdateRunStatus(ctx, run.ID, domain.RunStateRunning, domain.RunStateCompleted,
					map[string]any{"finished_at": time.Now(), "result": []byte(`{"ok":true}`)})
			})
			close(start)
			wg.Wait()
			close(results)

			succeeded, conflicts := 0, 0
			for err := range results {
				switch {
				case err == nil:
					succeeded++
				case errors.Is(err, store.ErrRunConflict):
					conflicts++
				default:
					require.NoError(t, err, "round %d", round)
				}
			}
			assert.Equal(t, 1, succeeded, "round %d: exactly one move wins", round)
			assert.Equal(t, 1, conflicts, "round %d: the loser is a conflict", round)

			got, err := q.GetRun(ctx, run.ID)
			require.NoError(t, err)
			require.Contains(t, []domain.RunStateName{domain.RunStateCanceled, domain.RunStateCompleted}, got.Status)
			if got.Status == domain.RunStateCanceled {
				assert.Empty(t, got.Result, "round %d: a canceled run carries no result", round)
			} else {
				assert.Empty(t, got.Error, "round %d: a completed run carries no cancel error", round)
			}
		}
	})

	t.Run("RUNS-130 a run timeout and a completion racing leave exactly one final state and one winner's fields", func(t *testing.T) {
		mustClean(t, ctx)
		for round := range 10 {
			run := executingRun(t, ctx, q, testutil.ID("project-runs-130"))

			start := make(chan struct{})
			results := make(chan error, 3)
			var wg conc.WaitGroup
			wg.Go(func() {
				<-start
				results <- q.UpdateRunStatus(ctx, run.ID, domain.RunStateRunning, domain.RunStateTimedOut,
					map[string]any{"finished_at": time.Now(), "error": "execution timed out"})
			})
			wg.Go(func() {
				<-start
				results <- q.UpdateRunStatus(ctx, run.ID, domain.RunStateRunning, domain.RunStateCompleted,
					map[string]any{"finished_at": time.Now(), "result": []byte(`{"ok":true}`)})
			})
			wg.Go(func() {
				<-start
				results <- q.UpdateRunStatus(ctx, run.ID, domain.RunStateRunning, domain.RunStateCanceled,
					map[string]any{"finished_at": time.Now(), "error": "canceled by user"})
			})
			close(start)
			wg.Wait()
			close(results)

			succeeded := 0
			for err := range results {
				if err == nil {
					succeeded++
					continue
				}
				require.ErrorIs(t, err, store.ErrRunConflict, "round %d: a loser is a conflict, got %v", round, err)
			}
			assert.Equal(t, 1, succeeded, "round %d: exactly one writer wins", round)

			got, err := q.GetRun(ctx, run.ID)
			require.NoError(t, err)
			require.True(t, got.Status.IsTerminal(), "round %d: status %s", round, got.Status)
			switch got.Status {
			case domain.RunStateCompleted:
				assert.Empty(t, got.Error)
			case domain.RunStateTimedOut:
				assert.Equal(t, "execution timed out", got.Error)
				assert.Empty(t, got.Result)
			case domain.RunStateCanceled:
				assert.Equal(t, "canceled by user", got.Error)
				assert.Empty(t, got.Result)
			default:
				require.Failf(t, "unexpected final state", "round %d: %s", round, got.Status)
			}
		}
	})

	t.Run("RUNS-130 a completion that loses to the run timeout is kept as a late result and in run_events", func(t *testing.T) {
		mustClean(t, ctx)
		projectID := testutil.ID("project-runs-130-late")
		run := executingRun(t, ctx, q, projectID)
		require.NoError(t, q.UpdateRunStatus(ctx, run.ID, domain.RunStateRunning, domain.RunStateTimedOut,
			map[string]any{"error": "execution timed out"}))

		err := q.UpdateRunStatus(ctx, run.ID, domain.RunStateRunning, domain.RunStateCompleted,
			map[string]any{"result": []byte(`{"ok":true}`)})
		require.ErrorIs(t, err, store.ErrRunConflict)
		// What the executor keeps for an answer whose write was refused.
		const loser = `{"status":"completed","result":{"ok":true}}`
		kept, err := q.RecordLateRunResult(ctx, scopedProject(projectID), run.ID, run.Attempt, json.RawMessage(loser))
		require.NoError(t, err)
		require.True(t, kept)

		got, err := q.GetRun(ctx, run.ID)
		require.NoError(t, err)
		assert.Equal(t, domain.RunStateTimedOut, got.Status)
		assert.Equal(t, "execution timed out", got.Error)
		assert.Empty(t, got.Result)

		var outcome, stored string
		require.NoError(t, testDB.Pool.QueryRow(ctx,
			`SELECT outcome, late_result::text FROM run_attempts WHERE run_id = $1 AND attempt_number = $2`,
			run.ID, run.Attempt).Scan(&outcome, &stored))
		assert.Equal(t, "timed_out", outcome)
		assert.JSONEq(t, loser, stored)

		assert.Equal(t, []string{"state_changed", "late_result"}, runTimelineTypes(t, ctx, run.ID))
		var level, data string
		require.NoError(t, testDB.Pool.QueryRow(ctx,
			`SELECT level, data::text FROM run_events WHERE run_id = $1 AND type = 'late_result'`, run.ID).
			Scan(&level, &data))
		assert.Equal(t, "warn", level)
		assert.JSONEq(t, `{"attempt":1}`, data)
		assert.Equal(t, []string{"timed_out"}, runOutboxStates(t, ctx, run.ID, "run.state_changed"),
			"the loser publishes nothing")
	})
}
