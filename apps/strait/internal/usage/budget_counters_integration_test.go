//go:build integration

package usage_test

import (
	"context"
	"errors"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sourcegraph/conc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
	"strait/internal/usage"
)

type counterRow struct {
	spent, reserved int64
}

func counter(t *testing.T, budgetID string) counterRow {
	t.Helper()
	var row counterRow
	require.NoError(t, testDB.Pool.QueryRow(t.Context(),
		`SELECT spent_microusd, reserved_microusd FROM cost_budget_counters WHERE budget_id = $1`, budgetID,
	).Scan(&row.spent, &row.reserved))
	return row
}

// assertCountersMatchLedger is the reconcile check: the ledger and the reservation rows are
// the record, and every counter says what they say for its window and scope.
func assertCountersMatchLedger(t *testing.T) {
	t.Helper()
	rows, err := testDB.Pool.Query(t.Context(), `
		SELECT c.budget_id::text, c.spent_microusd, c.reserved_microusd,
		       COALESCE((SELECT SUM(e.compute_cost_microusd) FROM billing_cost_events e
		                 JOIN projects p ON p.id = e.project_id
		                 WHERE (p.id = b.project_id OR p.org_id = b.org_id)
		                   AND (b.scope_kind <> 'job' OR e.job_id = b.scope_id)
		                   AND e.created_at >= c.window_from AND e.created_at < c.window_to), 0)::bigint,
		       COALESCE((SELECT SUM(r.amount_microusd) FROM cost_reservations r
		                 JOIN projects p ON p.id = r.project_id
		                 WHERE (p.id = b.project_id OR p.org_id = b.org_id)
		                   AND (b.scope_kind <> 'job' OR r.job_id = b.scope_id)), 0)::bigint
		FROM cost_budget_counters c JOIN cost_budgets b ON b.id = c.budget_id`)
	require.NoError(t, err)
	defer rows.Close()
	checked := 0
	for rows.Next() {
		var (
			id            string
			got, expected counterRow
		)
		require.NoError(t, rows.Scan(&id, &got.spent, &got.reserved, &expected.spent, &expected.reserved))
		assert.Equal(t, expected, got, "counter of budget %s", id)
		checked++
	}
	require.NoError(t, rows.Err())
	assert.Positive(t, checked, "no counter to reconcile")
}

// settleRunPrice records the run's own price, as the worker does when a call ends.
func settleRunPrice(ctx context.Context, t *testing.T, claim usage.RunClaim, amount int64) {
	t.Helper()
	scope, err := store.NewProjectScope(claim.ProjectID)
	require.NoError(t, err)
	_, err = store.New(testDB.Pool).SettleCost(ctx, scope, domain.CostCharge{
		Key: "strait:cost_recorded:" + claim.RunID, RunID: claim.RunID, ExecutionMode: "http",
		AmountMicroUSD: amount, At: time.Now(),
	})
	require.NoError(t, err)
}

// requeue takes the claim away from its holder, as the reaper does.
func requeue(t *testing.T, claim usage.RunClaim) {
	t.Helper()
	_, err := testDB.Pool.Exec(t.Context(),
		`UPDATE runs SET state = 'queued', ready_generation = ready_generation + 1 WHERE id = $1`, claim.RunID)
	require.NoError(t, err)
}

func orgBudgets(t *testing.T, f budgetFixture, limit int64) (domain.CostBudget, budgetFixture) {
	t.Helper()
	other := newProject()
	_, err := testDB.Pool.Exec(t.Context(),
		`INSERT INTO projects (id, org_id, name) VALUES ($1, org_id_of($2), 'second')`, other, f.org)
	require.NoError(t, err)
	orgScope, err := store.New(testDB.Pool).ResolveOrgScope(t.Context(), f.org)
	require.NoError(t, err)
	budget, err := newPGBudgets().SetOrgBudget(t.Context(), orgScope, domain.CostBudget{
		Period: domain.CostPeriodDay, LimitMicroUSD: limit, OnBreach: domain.CostBudgetBlock,
	})
	require.NoError(t, err)
	return budget, budgetFixtureIn(t, f.org, other)
}

func TestBudgetCountersPostgres(t *testing.T) {
	ctx := t.Context()
	const price = usage.HTTPCostPerRunMicrousd

	t.Run("USE-056 a claim with room is decided in one round trip after the budgets are read", func(t *testing.T) {
		f := newBudgetFixture(t)
		f.projectBudget(t, domain.CostPeriodMonth, 1000*price, domain.CostBudgetBlock)
		orgBudgets(t, f, 1000*price)
		trips := &testutil.RoundTrips{ScopedOnly: true}
		pool, err := testDB.TracedPool(ctx, trips)
		require.NoError(t, err)
		t.Cleanup(pool.Close)
		budgets := usage.NewBudgets(usage.NewPGBudgetStore(store.New(pool)), nil)
		require.NoError(t, budgets.Admit(ctx, f.claim(t)), "the first claim seeds the counters")
		claim := f.claim(t)
		// A statement is prepared on a connection's first use of it, which is not a cost of
		// every claim.
		require.NoError(t, budgets.Admit(ctx, f.claim(t)))
		trips.Reset()

		require.NoError(t, budgets.Admit(trips.Scope(ctx), claim))

		assert.EqualValues(t, 2, trips.Count())
	})

	t.Run("USE-056 USE-129 claims of two projects never pass the budgets they share", func(t *testing.T) {
		first := newBudgetFixture(t)
		org, second := orgBudgets(t, first, 3*price)
		own := first.projectBudget(t, domain.CostPeriodDay, 100*price, domain.CostBudgetBlock)
		var claims []usage.RunClaim
		for range 8 {
			claims = append(claims, first.claim(t), second.claim(t))
		}
		budgets := newPGBudgets()

		var admitted, refused atomic.Int64
		var wg conc.WaitGroup
		for _, claim := range claims {
			wg.Go(func() {
				switch err := budgets.Admit(ctx, claim); {
				case err == nil:
					admitted.Add(1)
				case errors.Is(err, usage.ErrBudgetExhausted):
					refused.Add(1)
				default:
					assert.NoError(t, err)
				}
			})
		}
		wg.Wait()

		assert.EqualValues(t, 3, admitted.Load())
		assert.EqualValues(t, 13, refused.Load())
		assert.Equal(t, counterRow{reserved: 3 * price}, counter(t, org.ID))
		assert.LessOrEqual(t, counter(t, own.ID).reserved, int64(3*price))
		assertCountersMatchLedger(t)
	})

	t.Run("USE-063 a counter of an earlier window is seeded again from the ledger", func(t *testing.T) {
		f := newBudgetFixture(t)
		budget := f.projectBudget(t, domain.CostPeriodMonth, 10*price, domain.CostBudgetBlock)
		budgets := newPGBudgets()
		first := f.claim(t)
		require.NoError(t, budgets.Admit(ctx, first))
		settleRunPrice(ctx, t, first, price)
		_, err := testDB.Pool.Exec(ctx, `
			UPDATE cost_budget_counters
			SET window_from = window_from - interval '1 month', window_to = window_from, spent_microusd = 1000000
			WHERE budget_id = $1`, budget.ID)
		require.NoError(t, err)

		require.NoError(t, budgets.Admit(ctx, f.claim(t)))

		assert.Equal(t, counterRow{spent: price, reserved: price}, counter(t, budget.ID))
	})

	t.Run("USE-056 a reservation that no longer counts does not refuse a claim", func(t *testing.T) {
		f := newBudgetFixture(t)
		budget := f.projectBudget(t, domain.CostPeriodDay, price, domain.CostBudgetBlock)
		budgets := newPGBudgets()
		lost := f.claim(t)
		require.NoError(t, budgets.Admit(ctx, lost))
		requeue(t, lost)

		require.NoError(t, budgets.Admit(ctx, f.claim(t)))

		assert.Equal(t, counterRow{reserved: price}, counter(t, budget.ID))
	})

	t.Run("USE-059 a held run keeps no reservation", func(t *testing.T) {
		f := newBudgetFixture(t)
		budget := f.projectBudget(t, domain.CostPeriodDay, 1000*price, domain.CostBudgetHold)
		budgets := newPGBudgets()
		claim := f.claim(t)
		require.NoError(t, budgets.Admit(ctx, claim))
		f.projectBudget(t, domain.CostPeriodDay, 0, domain.CostBudgetHold)

		require.ErrorIs(t, budgets.Admit(ctx, claim), usage.ErrBudgetHeld)

		assert.Equal(t, counterRow{}, counter(t, budget.ID))
		released, err := budgets.ReleaseHeld(ctx)
		require.NoError(t, err)
		assert.Zero(t, released, "no room, so nothing is released and nothing stays reserved")
		assert.Equal(t, counterRow{}, counter(t, budget.ID))
	})

	t.Run("USE-056 the counters match the ledger after claims, costs, expiry, deletes and reseeding", func(t *testing.T) {
		f := newBudgetFixture(t)
		org, other := orgBudgets(t, f, 1_000_000)
		f.projectBudget(t, domain.CostPeriodMonth, 1_000_000, domain.CostBudgetBlock)
		_, err := store.New(testDB.Pool).UpsertCostBudget(ctx, f.scope, domain.CostBudget{
			Scope: domain.CostBudgetJob, ScopeID: f.job.ID, Period: domain.CostPeriodDay,
			LimitMicroUSD: 1_000_000, OnBreach: domain.CostBudgetWarn,
		})
		require.NoError(t, err)
		budgets := newPGBudgets()
		var claims []usage.RunClaim
		for range 12 {
			claims = append(claims, f.claim(t), other.claim(t))
		}

		var wg conc.WaitGroup
		for i, claim := range claims {
			wg.Go(func() {
				assert.NoError(t, budgets.Admit(ctx, claim))
				switch i % 6 {
				case 0:
					settleRunPrice(ctx, t, claim, int64(100+i))
				case 1:
					requeue(t, claim)
				case 2:
					_, err := reportCost(ctx, t, budgets, claim, int64(7+i))
					assert.NoError(t, err)
				case 3:
					settleRunPrice(ctx, t, claim, int64(100+i))
					settleRunPrice(ctx, t, claim, int64(100+i))
				case 4:
					_, err := testDB.Pool.Exec(ctx, `DELETE FROM runs WHERE id = $1`, claim.RunID)
					assert.NoError(t, err)
				}
				if i%12 == 0 {
					// A dropped counter is seeded again while costs are still being written. Two
					// drops stay within the seeds one claim allows itself.
					_, err := testDB.Pool.Exec(ctx, `DELETE FROM cost_budget_counters WHERE budget_id = $1`, org.ID)
					assert.NoError(t, err)
				}
				if i%7 == 0 {
					_, err := budgets.ReleaseHeld(ctx)
					assert.NoError(t, err)
				}
			})
		}
		wg.Wait()
		require.NoError(t, budgets.Admit(ctx, f.claim(t)), "seeds whatever was dropped last")
		assertCountersMatchLedger(t)

		_, err = testDB.Pool.Exec(ctx, `DELETE FROM billing_cost_events WHERE project_id = $1`, other.project)
		require.NoError(t, err)
		assertCountersMatchLedger(t)
	})

	t.Run("USE-058 a warn budget over its limit still reserves and is announced once", func(t *testing.T) {
		f := newBudgetFixture(t)
		budget := f.projectBudget(t, domain.CostPeriodDay, price, domain.CostBudgetWarn)
		budgets := newPGBudgets()

		for i := range 3 {
			require.NoError(t, budgets.Admit(ctx, f.claim(t)), "claim "+strconv.Itoa(i))
		}

		assert.Equal(t, counterRow{reserved: 3 * price}, counter(t, budget.ID))
		var announced int
		require.NoError(t, testDB.Pool.QueryRow(ctx,
			`SELECT COUNT(*) FROM cost_budget_breaches WHERE budget_id = $1`, budget.ID).Scan(&announced))
		assert.Equal(t, 1, announced)
	})
}
