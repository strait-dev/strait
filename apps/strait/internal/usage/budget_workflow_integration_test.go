//go:build integration

package usage_test

import (
	"context"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/usage"
)

// workflowRun is a workflow run of the fixture's project, written directly: these tests are about its budget.
type workflowRun struct {
	id, workflow string
	claim        int64
}

func (f budgetFixture) workflowRun(t *testing.T) *workflowRun {
	t.Helper()
	ctx := t.Context()
	run := &workflowRun{id: uuid.NewString(), workflow: uuid.NewString()}
	version := uuid.NewString()
	_, err := testDB.Pool.Exec(ctx, `INSERT INTO workflows (id, project_id, slug) VALUES ($1, $2, $3)`,
		run.workflow, f.project, "wf-"+run.workflow)
	require.NoError(t, err)
	_, err = testDB.Pool.Exec(ctx, `
		INSERT INTO workflow_versions (id, project_id, workflow_id, code_version, definition_hash, name, max_attempts,
			dispatch_mode, queue_name, protocol_version)
		VALUES ($1, $2, $3, 'v1', decode(repeat('ab', 32), 'hex'), 'wf', 3, 'worker', 'default', '1.0')`,
		version, f.project, run.workflow)
	require.NoError(t, err)
	_, err = testDB.Pool.Exec(ctx, `
		INSERT INTO runs (id, project_id, kind, definition_id, version_id, state, attempt, max_attempts, queue_name,
			dispatch_mode, payload, triggered_by)
		VALUES ($1, $2, 'workflow', $3, $4, 'queued', 1, 3, 'default', 'worker', '{}', 'manual')`,
		run.id, f.project, run.workflow, version)
	require.NoError(t, err)
	return run
}

// call claims the workflow run for one call, as the queue does, and returns the claim the worker admits.
func (f budgetFixture) call(t *testing.T, run *workflowRun) usage.RunClaim {
	t.Helper()
	ctx := t.Context()
	require.NoError(t, testDB.Pool.QueryRow(ctx, `
		UPDATE runs SET state = 'running', ready_generation = ready_generation + 1, started_at = now()
		WHERE id = $1 RETURNING ready_generation`, run.id).Scan(&run.claim))
	_, err := testDB.Pool.Exec(ctx, `
		INSERT INTO run_attempts (run_id, project_id, attempt_number, claim_generation, lease_duration, heartbeat_at)
		VALUES ($1, $2, 1, $3, interval '1 hour', now())
		ON CONFLICT (run_id, attempt_number) DO UPDATE SET claim_generation = EXCLUDED.claim_generation,
			outcome = NULL, finished_at = NULL, heartbeat_at = now()`, run.id, f.project, run.claim)
	require.NoError(t, err)
	return usage.RunClaim{
		ProjectID: f.project, WorkflowID: run.workflow, RunID: run.id, Generation: run.claim, State: domain.RunStateRunning,
	}
}

// endCall ends the call of the run's claim, charged amount, and queues the run for its next call.
func (f budgetFixture) endCall(t *testing.T, run *workflowRun, amount int64) {
	t.Helper()
	_, err := store.New(testDB.Pool).EndWorkflowCall(t.Context(), f.scope, store.WorkflowCallEnd{
		RunID: run.id, Attempt: 1, Claim: run.claim,
		Charge: &store.WorkflowCallCharge{AmountMicroUSD: amount, Mode: "worker"},
	}, func(state store.WorkflowCallState) store.WorkflowCallMove {
		return store.WorkflowCallMove{To: domain.RunStateQueued}
	})
	require.NoError(t, err)
}

// charges returns the ledger rows of the run's calls by key.
func charges(t *testing.T, runID string) map[string]int64 {
	t.Helper()
	rows, err := testDB.Pool.Query(t.Context(),
		`SELECT idempotency_key, compute_cost_microusd FROM billing_cost_events WHERE run_id = $1`, runID)
	require.NoError(t, err)
	defer rows.Close()
	got := map[string]int64{}
	for rows.Next() {
		var key string
		var amount int64
		require.NoError(t, rows.Scan(&key, &amount))
		got[key] = amount
	}
	require.NoError(t, rows.Err())
	return got
}

func reservations(t *testing.T, runID string) int {
	t.Helper()
	var n int
	require.NoError(t, testDB.Pool.QueryRow(t.Context(),
		`SELECT count(*) FROM cost_reservations WHERE run_id = $1`, runID).Scan(&n))
	return n
}

// The cost budgets of a workflow run hold at each call as a job run's hold at its claim (decision of the founder,
// 2026-12-15): specs/budgets, BudgetsWorkflow, with BudgetsBrokenWorkflowAdmit (NoOverspend),
// BudgetsBrokenWorkflowSettle (CallSettledOnce) and BudgetsBrokenWorkflowHold (HeldRunKept).
func TestBudgetsWorkflowCalls_USE165(t *testing.T) {
	ctx := context.Background()

	t.Run("a call reserves under its workflow and is charged once per claim", func(t *testing.T) {
		f := newBudgetFixture(t)
		f.projectBudget(t, domain.CostPeriodDay, 1_000_000, domain.CostBudgetBlock)
		budgets := newPGBudgets()
		run := f.workflowRun(t)

		first := f.call(t, run)
		require.NoError(t, budgets.Admit(ctx, first))
		var workflowID, jobID *string
		require.NoError(t, testDB.Pool.QueryRow(ctx,
			`SELECT workflow_id::text, job_id::text FROM cost_reservations WHERE run_id = $1`, run.id).Scan(&workflowID, &jobID))
		require.NotNil(t, workflowID)
		assert.Equal(t, run.workflow, *workflowID, "the reservation names the workflow")
		assert.Nil(t, jobID)

		f.endCall(t, run, 700)
		f.endCall(t, run, 700) // a repeated end of the same claim
		assert.Zero(t, reservations(t, run.id), "the end settles the reservation of its claim")
		firstKey := usage.WorkflowCallChargeKey(run.id, first.Generation)
		assert.Equal(t, map[string]int64{firstKey: 700}, charges(t, run.id), "one charge for the call")

		second := f.call(t, run)
		require.NoError(t, budgets.Admit(ctx, second))
		f.endCall(t, run, 300)
		assert.Equal(t, map[string]int64{firstKey: 700, usage.WorkflowCallChargeKey(run.id, second.Generation): 300},
			charges(t, run.id), "each call is charged under its own claim")
		assert.Zero(t, reservations(t, run.id))
	})

	t.Run("a block budget refuses a call of a workflow run", func(t *testing.T) {
		f := newBudgetFixture(t)
		f.projectBudget(t, domain.CostPeriodDay, 0, domain.CostBudgetBlock)
		run := f.workflowRun(t)
		require.ErrorIs(t, newPGBudgets().Admit(ctx, f.call(t, run)), usage.ErrBudgetExhausted)
		assert.Zero(t, reservations(t, run.id))
	})

	t.Run("a hold budget pauses a workflow run with a hold that names it, and releases it once", func(t *testing.T) {
		f := newBudgetFixture(t)
		f.projectBudget(t, domain.CostPeriodDay, 0, domain.CostBudgetHold)
		budgets := newPGBudgets()
		run := f.workflowRun(t)
		require.ErrorIs(t, budgets.Admit(ctx, f.call(t, run)), usage.ErrBudgetHeld)
		assert.Equal(t, "paused", runState(t, run.id))
		var workflowID, jobID *string
		require.NoError(t, testDB.Pool.QueryRow(ctx,
			`SELECT workflow_id::text, job_id::text FROM cost_holds WHERE run_id = $1`, run.id).Scan(&workflowID, &jobID))
		require.NotNil(t, workflowID)
		assert.Equal(t, run.workflow, *workflowID)
		assert.Nil(t, jobID)
		holds, err := store.New(testDB.Pool).ListCostHolds(ctx, f.scope, 10)
		require.NoError(t, err)
		require.Len(t, holds, 1)
		assert.Equal(t, run.workflow, holds[0].WorkflowID, "the hold a person approves names the workflow")

		f.projectBudget(t, domain.CostPeriodDay, 1_000_000, domain.CostBudgetHold)
		_, err = budgets.ReleaseHeld(ctx)
		require.NoError(t, err)
		_, err = budgets.ReleaseHeld(ctx)
		require.NoError(t, err)
		assert.Equal(t, "queued", runState(t, run.id), "the held run is kept and queued again")
	})

	t.Run("the budgets of two projects stay apart", func(t *testing.T) {
		spent, other := newBudgetFixture(t), newBudgetFixture(t)
		spent.projectBudget(t, domain.CostPeriodDay, 1000, domain.CostBudgetBlock)
		other.projectBudget(t, domain.CostPeriodDay, 1000, domain.CostBudgetBlock)
		budgets := newPGBudgets()

		run := spent.workflowRun(t)
		require.NoError(t, budgets.Admit(ctx, spent.call(t, run)))
		spent.endCall(t, run, 1000)
		require.ErrorIs(t, budgets.Admit(ctx, spent.call(t, run)), usage.ErrBudgetExhausted,
			"the project that spent its budget is refused")

		elsewhere := other.workflowRun(t)
		require.NoError(t, budgets.Admit(ctx, other.call(t, elsewhere)), "the other project's budget is its own")
		var counted int64
		require.NoError(t, testDB.Pool.QueryRow(ctx,
			`SELECT COALESCE(sum(compute_cost_microusd), 0) FROM billing_cost_events WHERE project_id = $1`, other.project).
			Scan(&counted))
		assert.Zero(t, counted, "no charge of one project is written to the other")
	})
}

// announcer records the workflow runs a transaction announces, with their state as the transaction sees them. The
// first cold passes report the route not set up, as a queue does before PrepareRoutes.
type announcer struct {
	cold      int
	passes    int
	prepared  []string
	announced []string
}

type unprepared struct{ keys []string }

func (u unprepared) Error() string                 { return "queue route not set up" }
func (u unprepared) UnpreparedRouteKeys() []string { return u.keys }

func (a *announcer) AnnounceQueuedInTx(ctx context.Context, tx store.DBTX, runs []*domain.JobRun) error {
	a.passes++
	if a.cold > 0 {
		a.cold--
		return unprepared{keys: []string{"worker"}}
	}
	for _, run := range runs {
		var state string
		if err := tx.QueryRow(ctx, `SELECT state FROM runs WHERE id = $1`, run.ID).Scan(&state); err != nil {
			return err
		}
		a.announced = append(a.announced, run.ID+":"+state)
	}
	return nil
}

func (a *announcer) PrepareRoutes(_ context.Context, keys []string) error {
	a.prepared = append(a.prepared, keys...)
	return nil
}

// A workflow run a budget releases gets its ready event in the transaction that queues it, as one a registration
// releases does, not from the reconciler later (specs/budgets, HeldRunKept). A route not set up rolls the
// transaction back, is set up with no transaction held, and the release runs again.
func TestBudgetsReleaseAWorkflowRunWithItsReadyEvent_USE165(t *testing.T) {
	ctx := context.Background()
	held := func(t *testing.T, cold int) (budgetFixture, *workflowRun, *usage.Budgets, *announcer) {
		t.Helper()
		f := newBudgetFixture(t)
		f.projectBudget(t, domain.CostPeriodDay, 0, domain.CostBudgetHold)
		run := f.workflowRun(t)
		require.ErrorIs(t, newPGBudgets().Admit(ctx, f.call(t, run)), usage.ErrBudgetHeld)
		q := store.New(testDB.Pool)
		a := &announcer{cold: cold}
		q.SetWorkflowQueuedAnnouncer(a)
		return f, run, usage.NewBudgets(usage.NewPGBudgetStore(q), nil), a
	}

	t.Run("a release by room", func(t *testing.T) {
		f, run, budgets, a := held(t, 0)
		f.projectBudget(t, domain.CostPeriodDay, 1_000_000, domain.CostBudgetHold)
		_, err := budgets.ReleaseHeld(ctx)
		require.NoError(t, err)
		assert.Equal(t, []string{run.id + ":queued"}, a.announced, "the event goes out with the move")
	})

	t.Run("an approval", func(t *testing.T) {
		f, run, budgets, a := held(t, 0)
		require.NoError(t, budgets.Approve(ctx, f.scope, run.id, usage.BudgetApprover{ID: "person", Project: true}))
		assert.Equal(t, []string{run.id + ":queued"}, a.announced)
		assert.Equal(t, "queued", runState(t, run.id))
	})

	t.Run("a cold route", func(t *testing.T) {
		f, run, budgets, a := held(t, 1)
		require.NoError(t, budgets.Approve(ctx, f.scope, run.id, usage.BudgetApprover{ID: "person", Project: true}))
		assert.Equal(t, 2, a.passes, "the first pass found the route cold and rolled back")
		assert.Equal(t, []string{"worker"}, a.prepared)
		assert.Equal(t, []string{run.id + ":queued"}, a.announced)
		assert.Equal(t, "queued", runState(t, run.id))
	})
}

// A reservation or a hold names a workflow that exists, and exactly one definition: the keys and checks of 000114,
// validated by 000115.
func TestCostRowsOfAWorkflowNameAnExistingWorkflow_USE165(t *testing.T) {
	ctx := context.Background()
	f := newBudgetFixture(t)
	run := f.workflowRun(t)
	for _, table := range []struct{ insert, both string }{
		{
			insert: `INSERT INTO cost_reservations (run_id, project_id, workflow_id, claim_generation, amount_microusd) VALUES ($1, $2, $3, 1, 1)`,
			both:   `INSERT INTO cost_reservations (run_id, project_id, job_id, workflow_id, claim_generation, amount_microusd) VALUES ($1, $2, $3, $4, 1, 1)`,
		},
		{
			insert: `INSERT INTO cost_holds (run_id, project_id, workflow_id, budget_ids, reason) VALUES ($1, $2, $3, '{}', 'held')`,
			both:   `INSERT INTO cost_holds (run_id, project_id, job_id, workflow_id, budget_ids, reason) VALUES ($1, $2, $3, $4, '{}', 'held')`,
		},
	} {
		_, err := testDB.Pool.Exec(ctx, table.insert, run.id, f.project, uuid.NewString())
		require.Error(t, err, "a missing workflow is refused")
		assert.Contains(t, err.Error(), "workflow_id_fkey")
		_, err = testDB.Pool.Exec(ctx, table.both, run.id, f.project, f.job.ID, run.workflow)
		require.Error(t, err, "a row names one definition")
		assert.Contains(t, err.Error(), "definition_check")
	}
	var valid int
	require.NoError(t, testDB.Pool.QueryRow(ctx, `
		SELECT count(*) FROM pg_constraint WHERE convalidated AND conname IN (
			'cost_reservations_workflow_id_fkey', 'cost_reservations_definition_check',
			'cost_holds_workflow_id_fkey', 'cost_holds_definition_check')`).Scan(&valid))
	assert.Equal(t, 4, valid, "the keys and checks are validated")
}
