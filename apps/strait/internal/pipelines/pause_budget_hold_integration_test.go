//go:build integration

package pipelines_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/usage"
)

// heldStep is a pipeline run whose one step a budget holds, and limit changes that budget.
func heldStep(t *testing.T) (s *timerStack, run *domain.PipelineRun, work string, budgets *usage.Budgets, limit func(int64)) {
	t.Helper()
	ctx := context.Background()
	s = newTimerStack(t)
	budgets = usage.NewBudgets(usage.NewPGBudgetStore(s.queries), nil)
	limit = func(microUSD int64) {
		_, err := s.queries.UpsertCostBudget(ctx, s.scope(t), domain.CostBudget{
			Scope: domain.CostBudgetProject, Period: domain.CostPeriodDay, LimitMicroUSD: microUSD, OnBreach: domain.CostBudgetHold,
		})
		require.NoError(t, err)
	}
	limit(0)
	run = s.run(t, jobStep("work"))
	work = s.step(t, run.ID, "work").JobRunID
	require.NoError(t, s.queries.UpdateRunStatus(ctx, work, domain.RunStateQueued, domain.RunStateRunning, nil))
	require.ErrorIs(t, budgets.Admit(ctx, s.claimOf(t, work)), usage.ErrBudgetHeld)
	require.Equal(t, domain.RunStatePaused, s.runState(t, work))
	return s, run, work, budgets, limit
}

// claimOf is the claim that holds the running job run.
func (s *timerStack) claimOf(t *testing.T, runID string) usage.RunClaim {
	t.Helper()
	claim := usage.RunClaim{ProjectID: s.project, JobID: s.jobID, RunID: runID, State: domain.RunStateRunning}
	require.NoError(t, s.db.Pool.QueryRow(context.Background(),
		`SELECT ready_generation FROM runs WHERE id = $1`, runID).Scan(&claim.Generation))
	return claim
}

// PIPE-281: a step that a budget holds stays held while its pipeline run is paused, also when the budget has room
// again. The resume queues it. In a run that is not paused, the room queues it.
func TestConform_PIPE281_ABudgetDoesNotReleaseAStepOfAPausedRun(t *testing.T) {
	ctx := context.Background()
	t.Run("PIPE-281 the run goes on", func(t *testing.T) {
		s, _, work, budgets, limit := heldStep(t)
		limit(1_000_000)
		released, err := budgets.ReleaseHeld(ctx)
		require.NoError(t, err)
		assert.Equal(t, 1, released)
		assert.Equal(t, domain.RunStateQueued, s.runState(t, work))
	})

	t.Run("PIPE-281 the run is paused", func(t *testing.T) {
		s, run, work, budgets, limit := heldStep(t)
		s.pause(t, run.ID)
		limit(1_000_000)
		_, err := budgets.ReleaseHeld(ctx)
		require.NoError(t, err)
		assert.Equal(t, domain.RunStatePaused, s.runState(t, work), "a step of a paused run was queued")

		require.NoError(t, s.callback.ResumePipelineRun(ctx, run.ID))
		_, err = budgets.ReleaseHeld(ctx)
		require.NoError(t, err)
		assert.Equal(t, domain.RunStateQueued, s.runState(t, work))
		_, err = s.queries.GetCostHold(ctx, s.scope(t), work)
		assert.ErrorIs(t, err, store.ErrCostHoldNotFound)
	})
}
