//go:build integration

package usage_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/usage"
)

// A budget hold ends only the pause that it made. A person who resumes a held run owns what
// happens next: a later pause is theirs, and neither a sweep nor an approval ends it.
func TestBudgetHoldAfterResume_USE200(t *testing.T) {
	ctx := t.Context()
	q := store.New(testDB.Pool)

	// resumed holds a run, gives its budget room, and resumes and claims the run as
	// POST /v1/runs/{id}/resume and the next claim do. The hold is still open.
	resumed := func(t *testing.T) (budgetFixture, usage.RunClaim) {
		t.Helper()
		f := newBudgetFixture(t)
		f.projectBudget(t, domain.CostPeriodDay, 0, domain.CostBudgetHold)
		claim := f.claim(t)
		require.ErrorIs(t, newPGBudgets().Admit(ctx, claim), usage.ErrBudgetHeld)
		f.projectBudget(t, domain.CostPeriodDay, 1000, domain.CostBudgetHold)
		return f, resumeAndClaim(t, q, claim)
	}
	// later makes the run leave its claim after the admission, and sweeps.
	later := func(t *testing.T, claim usage.RunClaim, to domain.RunStateName) {
		t.Helper()
		var fields map[string]any
		if to.IsFinal() {
			fields = map[string]any{"finished_at": time.Now()}
		}
		require.NoError(t, q.UpdateRunStatus(ctx, claim.RunID, domain.RunStateRunning, to, fields))
		_, err := newPGBudgets().ReleaseHeld(ctx)
		require.NoError(t, err)
		assert.Equal(t, string(to), runState(t, claim.RunID), "a sweep moved a run that its budget no longer holds")
	}
	noHold := func(t *testing.T, f budgetFixture) {
		t.Helper()
		holds, err := newPGBudgets().ListHolds(ctx, f.scope)
		require.NoError(t, err)
		assert.Empty(t, holds, "the sweep closes a hold that is over")
	}

	t.Run("USE-200 a person's pause after a resume is kept", func(t *testing.T) {
		f, claim := resumed(t)
		require.NoError(t, newPGBudgets().Admit(ctx, claim))

		later(t, claim, domain.RunStatePaused)

		noHold(t, f)
	})

	t.Run("USE-200 a person's pause is kept when the run was admitted with no budget left", func(t *testing.T) {
		f, claim := resumed(t)
		_, err := testDB.Pool.Exec(ctx, `DELETE FROM cost_budgets WHERE project_id = $1`, f.project)
		require.NoError(t, err)
		require.NoError(t, newPGBudgets().Admit(ctx, claim))

		later(t, claim, domain.RunStatePaused)

		noHold(t, f)
	})

	t.Run("USE-200 a person's pause before the claim is checked is kept", func(t *testing.T) {
		f, claim := resumed(t)
		require.NoError(t, q.UpdateRunStatus(ctx, claim.RunID, domain.RunStateRunning, domain.RunStatePaused, nil))
		require.NoError(t, newPGBudgets().Admit(ctx, claim))

		_, err := newPGBudgets().ReleaseHeld(ctx)

		require.NoError(t, err)
		assert.Equal(t, "paused", runState(t, claim.RunID))
		noHold(t, f)
	})

	t.Run("USE-200 an approval of the old hold does not end a person's pause", func(t *testing.T) {
		f, claim := resumed(t)
		require.NoError(t, newPGBudgets().Admit(ctx, claim))
		require.NoError(t, q.UpdateRunStatus(ctx, claim.RunID, domain.RunStateRunning, domain.RunStatePaused, nil))

		err := newPGBudgets().Approve(ctx, f.scope, claim.RunID, usage.BudgetApprover{ID: "user-1", Project: true})

		require.ErrorIs(t, err, usage.ErrBudgetHoldNotPaused)
		assert.Equal(t, "paused", runState(t, claim.RunID))
	})

	t.Run("USE-201 a run canceled after a resume stays canceled", func(t *testing.T) {
		f, claim := resumed(t)
		require.NoError(t, newPGBudgets().Admit(ctx, claim))

		later(t, claim, domain.RunStateCanceled)

		noHold(t, f)
	})

	t.Run("USE-201 a run that finished after a resume stays finished", func(t *testing.T) {
		f, claim := resumed(t)
		require.NoError(t, newPGBudgets().Admit(ctx, claim))

		later(t, claim, domain.RunStateCompleted)

		noHold(t, f)
	})

	t.Run("USE-202 a resumed run that the budget holds again is released when there is room", func(t *testing.T) {
		f, claim := resumed(t)
		f.projectBudget(t, domain.CostPeriodDay, 0, domain.CostBudgetHold)
		require.ErrorIs(t, newPGBudgets().Admit(ctx, claim), usage.ErrBudgetHeld)
		_, err := newPGBudgets().ReleaseHeld(ctx)
		require.NoError(t, err)
		require.Equal(t, "paused", runState(t, claim.RunID), "there is no room yet")
		f.projectBudget(t, domain.CostPeriodDay, 1000, domain.CostBudgetHold)

		_, err = newPGBudgets().ReleaseHeld(ctx)

		require.NoError(t, err)
		assert.Equal(t, "queued", runState(t, claim.RunID))
	})

	t.Run("USE-202 a hold opened before it recorded its claim is still released", func(t *testing.T) {
		f := newBudgetFixture(t)
		f.projectBudget(t, domain.CostPeriodDay, 0, domain.CostBudgetHold)
		claim := f.claim(t)
		require.ErrorIs(t, newPGBudgets().Admit(ctx, claim), usage.ErrBudgetHeld)
		_, err := testDB.Pool.Exec(ctx, `UPDATE cost_holds SET run_generation = NULL WHERE run_id = $1`, claim.RunID)
		require.NoError(t, err)
		f.projectBudget(t, domain.CostPeriodDay, 1000, domain.CostBudgetHold)

		_, err = newPGBudgets().ReleaseHeld(ctx)

		require.NoError(t, err)
		assert.Equal(t, "queued", runState(t, claim.RunID))
	})
}

// resumeAndClaim moves a paused run as a resume and the next claim do, and returns that claim.
func resumeAndClaim(t *testing.T, q *store.Queries, claim usage.RunClaim) usage.RunClaim {
	t.Helper()
	ctx := t.Context()
	require.NoError(t, q.UpdateRunStatus(ctx, claim.RunID, domain.RunStatePaused, domain.RunStateQueued,
		map[string]any{"started_at": nil, "finished_at": nil}))
	require.NoError(t, q.UpdateRunStatus(ctx, claim.RunID, domain.RunStateQueued, domain.RunStateRunning,
		map[string]any{"started_at": time.Now()}))
	require.NoError(t, testDB.Pool.QueryRow(ctx, `SELECT ready_generation FROM runs WHERE id = $1`, claim.RunID).Scan(&claim.Generation))
	return claim
}

// USE-211: a pause of a workflow run that a budget holds is a person's pause from then on.
func TestPauseOfAHeldWorkflowRun_USE211(t *testing.T) {
	ctx := t.Context()
	q := store.New(testDB.Pool)
	f := newBudgetFixture(t)
	f.projectBudget(t, domain.CostPeriodDay, 0, domain.CostBudgetHold)
	budgets := newPGBudgets()
	run := f.workflowRun(t)
	require.ErrorIs(t, budgets.Admit(ctx, f.call(t, run)), usage.ErrBudgetHeld)

	paused, err := q.PauseWorkflowRun(ctx, f.scope, run.id)
	require.NoError(t, err)
	assert.True(t, paused.Changed, "the pause counts, so it is audited")
	assert.Equal(t, domain.RunStatePaused, paused.To)
	again, err := q.PauseWorkflowRun(ctx, f.scope, run.id)
	require.NoError(t, err)
	assert.False(t, again.Changed, "a second pause changes nothing")

	f.projectBudget(t, domain.CostPeriodDay, 1_000_000, domain.CostBudgetHold)
	_, err = budgets.ReleaseHeld(ctx)
	require.NoError(t, err)
	assert.Equal(t, "paused", runState(t, run.id), "a budget with room ended the pause of a person")
	err = budgets.Approve(ctx, f.scope, run.id, usage.BudgetApprover{ID: "user-1", Project: true})
	require.ErrorIs(t, err, store.ErrCostHoldNotFound)
	holds, err := budgets.ListHolds(ctx, f.scope)
	require.NoError(t, err)
	assert.Empty(t, holds)

	// The resume ends the pause, and the next call is checked against the budgets again.
	f.projectBudget(t, domain.CostPeriodDay, 0, domain.CostBudgetHold)
	resumed, err := q.ResumeWorkflowRun(ctx, f.scope, run.id, nil)
	require.NoError(t, err)
	assert.Equal(t, domain.RunStateQueued, resumed.To)
	require.ErrorIs(t, budgets.Admit(ctx, f.call(t, run)), usage.ErrBudgetHeld)
	f.projectBudget(t, domain.CostPeriodDay, 1_000_000, domain.CostBudgetHold)
	_, err = budgets.ReleaseHeld(ctx)
	require.NoError(t, err)
	assert.Equal(t, "queued", runState(t, run.id), "a hold that nobody paused ends with the room")
}
