//go:build integration

package usage_test

import (
	"strconv"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

// A call whose claim was lost is not charged, and its reservation, which no longer counts against the budget,
// expires with the next sweep (USE-165).
func TestBudgetsLostClaimOfAWorkflowCall_USE165(t *testing.T) {
	ctx := t.Context()
	f := newBudgetFixture(t)
	f.projectBudget(t, domain.CostPeriodDay, 1_000_000, domain.CostBudgetBlock)
	budgets := newPGBudgets()
	run := f.workflowRun(t)

	lost := f.call(t, run)
	require.NoError(t, budgets.Admit(ctx, lost))
	require.Equal(t, 1, reservations(t, run.id))

	// The lease of the call runs out and the run is claimed again: the first claim is no longer the run's.
	_, err := testDB.Pool.Exec(ctx, `UPDATE runs SET state = 'queued' WHERE id = $1`, run.id)
	require.NoError(t, err)
	next := f.call(t, run)
	require.Greater(t, next.Generation, lost.Generation)

	// The old call answers late, with a cost. Its claim does not hold the run, so it writes no charge.
	_, err = store.New(testDB.Pool).EndWorkflowCall(ctx, f.scope, store.WorkflowCallEnd{
		RunID: run.id, Attempt: 1, Claim: lost.Generation,
		Charge: &store.WorkflowCallCharge{AmountMicroUSD: 900, Mode: "worker"},
	}, func(store.WorkflowCallState) store.WorkflowCallMove {
		return store.WorkflowCallMove{To: domain.RunStateQueued}
	})
	require.NoError(t, err)
	assert.Empty(t, charges(t, run.id), "a lost claim is not charged")

	// The reservation of the lost claim stays until a sweep finds that it no longer counts, and the new claim is
	// admitted beside it, then charged once.
	require.NoError(t, budgets.Admit(ctx, next))
	assert.Equal(t, 1, reservations(t, run.id), "a run has one reservation: the new claim took the place of the old")
	var claim int64
	require.NoError(t, testDB.Pool.QueryRow(ctx, `SELECT claim_generation FROM cost_reservations WHERE run_id = $1`, run.id).Scan(&claim))
	assert.Equal(t, next.Generation, claim, "what stays is the reservation of the claim that holds the run")

	f.endCall(t, run, 300)
	assert.Equal(t, map[string]int64{"strait:cost_recorded:" + run.id + ":" + itoa(next.Generation): 300}, charges(t, run.id),
		"only the claim that held the run is charged")
	assert.Zero(t, reservations(t, run.id))

	// A reservation of a claim that was lost and never replaced expires in the sweep.
	other := f.workflowRun(t)
	stale := f.call(t, other)
	require.NoError(t, budgets.Admit(ctx, stale))
	_, err = testDB.Pool.Exec(ctx, `UPDATE runs SET ready_generation = ready_generation + 1, state = 'queued' WHERE id = $1`, other.id)
	require.NoError(t, err)
	require.Equal(t, 1, reservations(t, other.id))
	_, err = budgets.ReleaseHeld(ctx)
	require.NoError(t, err)
	assert.Zero(t, reservations(t, other.id), "the reservation of a lost claim expires")
}

func itoa(n int64) string { return strconv.FormatInt(n, 10) }
