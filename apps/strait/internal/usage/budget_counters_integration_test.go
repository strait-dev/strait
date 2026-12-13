//go:build integration

package usage_test

import (
	"context"
	"errors"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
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
	require.NoError(t, testDB.Pool.QueryRow(t.Context(), `
		SELECT c.spent_microusd + COALESCE(s.spent, 0), c.reserved_microusd + COALESCE(s.reserved, 0)
		FROM cost_budget_counters c
		LEFT JOIN LATERAL (
			SELECT SUM(spent_microusd)::bigint AS spent, SUM(reserved_microusd)::bigint AS reserved
			FROM cost_budget_counter_shards WHERE budget_id = c.budget_id) s ON true
		WHERE c.budget_id = $1`, budgetID,
	).Scan(&row.spent, &row.reserved))
	return row
}

// dropCounter removes a budget's counter, and with it the shards, the way a seeding replaces
// them: with the owner's seed lock held exclusive, which every cost holds shared while it counts.
func dropCounter(ctx context.Context, budgetID string) error {
	tx, err := testDB.Pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err := tx.Exec(ctx, `
		SELECT pg_advisory_xact_lock(cost_budget_seed_key(COALESCE(b.org_id, cost_budget_owner(b.project_id))))
		FROM cost_budgets b WHERE b.id = $1`, budgetID); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `DELETE FROM cost_budget_counters WHERE budget_id = $1`, budgetID); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// assertCountersMatchLedger is the reconcile check: the ledger and the reservation rows are
// the record, and every counter says what they say for its window and scope.
func assertCountersMatchLedger(t *testing.T) {
	t.Helper()
	rows, err := testDB.Pool.Query(t.Context(), `
		SELECT c.budget_id::text, c.spent_microusd + COALESCE(sh.spent, 0), c.reserved_microusd + COALESCE(sh.reserved, 0),
		       COALESCE((SELECT SUM(e.compute_cost_microusd) FROM billing_cost_events e
		                 JOIN projects p ON p.id = e.project_id
		                 WHERE (p.id = b.project_id OR p.org_id = b.org_id)
		                   AND (b.scope_kind <> 'job' OR e.job_id = b.scope_id)
		                   AND e.created_at >= c.window_from AND e.created_at < c.window_to), 0)::bigint,
		       COALESCE((SELECT SUM(r.amount_microusd) FROM cost_reservations r
		                 JOIN projects p ON p.id = r.project_id
		                 WHERE (p.id = b.project_id OR p.org_id = b.org_id)
		                   AND (b.scope_kind <> 'job' OR r.job_id = b.scope_id)), 0)::bigint
		FROM cost_budget_counters c JOIN cost_budgets b ON b.id = c.budget_id
		LEFT JOIN LATERAL (
			SELECT SUM(spent_microusd)::bigint AS spent, SUM(reserved_microusd)::bigint AS reserved
			FROM cost_budget_counter_shards WHERE budget_id = c.budget_id) sh ON true`)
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
	require.NoError(t, settleRunPriceErr(ctx, claim, amount))
}

// settleRunPriceErr is settleRunPrice for a goroutine, which cannot stop its test.
func settleRunPriceErr(ctx context.Context, claim usage.RunClaim, amount int64) error {
	scope, err := store.NewProjectScope(claim.ProjectID)
	if err != nil {
		return err
	}
	_, err = store.New(testDB.Pool).SettleCost(ctx, scope, domain.CostCharge{
		Key: "strait:cost_recorded:" + claim.RunID, RunID: claim.RunID, ExecutionMode: "http",
		AmountMicroUSD: amount, At: time.Now(),
	})
	return err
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

	for _, tc := range []struct {
		name       string
		budgeted   bool
		statements int64
	}{
		{name: "without a budget", statements: 7},
		{name: "with a budget", budgeted: true, statements: 8},
	} {
		t.Run("USE-056 a run's cost is recorded in four round trips "+tc.name, func(t *testing.T) {
			f := newBudgetFixture(t)
			budgets := newPGBudgets()
			if tc.budgeted {
				f.projectBudget(t, domain.CostPeriodMonth, 1000*price, domain.CostBudgetBlock)
			}
			// The pool is the application's: the role of the deployment behind the scoped pool,
			// which names the project once, when a transaction begins.
			trips := &testutil.RoundTrips{ScopedOnly: true}
			traced, err := testDB.TracedPool(ctx, trips)
			require.NoError(t, err)
			t.Cleanup(traced.Close)
			config := traced.Config()
			config.AfterConnect = func(ctx context.Context, conn *pgx.Conn) error {
				_, err := conn.Exec(ctx, "SET ROLE strait_app")
				return err
			}
			pool, err := pgxpool.NewWithConfig(ctx, config)
			require.NoError(t, err)
			t.Cleanup(pool.Close)
			costs := usage.NewCostPGStore(store.NewScopedPool(pool, pool, false))
			record := func(ctx context.Context, claim usage.RunClaim) {
				recorded, err := costs.RecordCostEvent(ctx, &usage.CostRecord{
					ProjectID: claim.ProjectID, RunID: claim.RunID, ComputeCostMicro: price, CreatedAt: time.Now(),
				}, "strait:cost_recorded:"+claim.RunID, "http")
				require.NoError(t, err)
				require.True(t, recorded)
			}
			// A statement is prepared on a connection's first use of it, which is not a cost of
			// every record; the claim also seeds the counter of a budget.
			for range 2 {
				claim := f.claim(t)
				require.NoError(t, budgets.Admit(ctx, claim))
				record(ctx, claim)
			}
			claim := f.claim(t)
			require.NoError(t, budgets.Admit(ctx, claim))
			trips.Reset()

			record(trips.Scope(ctx), claim)

			assert.EqualValues(t, 4, trips.Count())
			assert.LessOrEqual(t, trips.Statements(), tc.statements)
		})
	}

	t.Run("USE-056 USE-129 claims of two projects never pass the budgets they share", func(t *testing.T) {
		first := newBudgetFixture(t)
		org, second := orgBudgets(t, first, 3*price)
		own := first.projectBudget(t, domain.CostPeriodDay, 100*price, domain.CostBudgetBlock)
		claims := make([]usage.RunClaim, 0, 16)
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
		assert.LessOrEqual(t, counter(t, own.ID).reserved, 3*price)
		assertCountersMatchLedger(t)
	})

	t.Run("USE-056 USE-129 admissions racing settles never let spent and reserved pass a block limit", func(t *testing.T) {
		const room = 6
		f := newBudgetFixture(t)
		budget := f.projectBudget(t, domain.CostPeriodDay, room*price, domain.CostBudgetBlock)
		budgets := newPGBudgets()
		claims := make([]usage.RunClaim, 31)
		for i := range claims {
			claims[i] = f.claim(t)
		}

		// A reader of the counter that runs the whole time: what the shards and the counter row
		// hold together is what admission checks, so it must never be seen past the limit.
		stop := make(chan struct{})
		var over atomic.Int64
		var observer conc.WaitGroup
		observer.Go(func() {
			for {
				select {
				case <-stop:
					return
				default:
				}
				var spent, reserved int64
				err := testDB.Pool.QueryRow(ctx, `
					SELECT c.spent_microusd + COALESCE(s.spent, 0), c.reserved_microusd + COALESCE(s.reserved, 0)
					FROM cost_budget_counters c
					LEFT JOIN LATERAL (
						SELECT SUM(spent_microusd)::bigint AS spent, SUM(reserved_microusd)::bigint AS reserved
						FROM cost_budget_counter_shards WHERE budget_id = c.budget_id) s ON true
					WHERE c.budget_id = $1`, budget.ID).Scan(&spent, &reserved)
				switch {
				case errors.Is(err, pgx.ErrNoRows):
					// The first claim has not seeded the counter yet.
				case err != nil || spent+reserved > room*price:
					over.Add(1)
				}
			}
		})

		// Every claim asks for room while the claims that got it settle: the settle turns a
		// reservation into spend, so it frees nothing and never makes room for another claim.
		var admitted, refused atomic.Int64
		var wg conc.WaitGroup
		for _, claim := range claims {
			wg.Go(func() {
				switch err := budgets.Admit(ctx, claim); {
				case err == nil:
					admitted.Add(1)
					require.NoError(t, settleRunPriceErr(ctx, claim, price))
				case errors.Is(err, usage.ErrBudgetExhausted):
					refused.Add(1)
				default:
					assert.NoError(t, err)
				}
			})
		}
		wg.Wait()
		close(stop)
		observer.Wait()

		assert.EqualValues(t, 0, over.Load(), "the counter was seen past the limit, or could not be read")
		assert.EqualValues(t, room, admitted.Load())
		assert.EqualValues(t, len(claims)-room, refused.Load())
		assert.Equal(t, counterRow{spent: room * price}, counter(t, budget.ID))
		assertCountersMatchLedger(t)
	})

	t.Run("USE-063 concurrent settles of one budget leave its shards summing to the ledger", func(t *testing.T) {
		f := newBudgetFixture(t)
		budget := f.projectBudget(t, domain.CostPeriodMonth, 1000*price, domain.CostBudgetBlock)
		budgets := newPGBudgets()
		claims := make([]usage.RunClaim, 40)
		for i := range claims {
			claims[i] = f.claim(t)
			require.NoError(t, budgets.Admit(ctx, claims[i]))
		}
		costs := usage.NewCostPGStore(testDB.Pool)

		var wg conc.WaitGroup
		for _, claim := range claims {
			wg.Go(func() {
				recorded, err := costs.RecordCostEvent(ctx, &usage.CostRecord{
					ProjectID: claim.ProjectID, RunID: claim.RunID, ComputeCostMicro: price, CreatedAt: time.Now(),
				}, "strait:cost_recorded:"+claim.RunID, "http")
				require.NoError(t, err)
				assert.True(t, recorded)
			})
		}
		wg.Wait()

		assert.Equal(t, counterRow{spent: int64(len(claims)) * price}, counter(t, budget.ID))
		assertCountersMatchLedger(t)
	})

	t.Run("USE-063 a budget deleted while its costs are counted fails none of them", func(t *testing.T) {
		f := newBudgetFixture(t)
		budget := f.projectBudget(t, domain.CostPeriodMonth, 1000*price, domain.CostBudgetBlock)
		budgets := newPGBudgets()
		claims := make([]usage.RunClaim, 24)
		for i := range claims {
			claims[i] = f.claim(t)
			require.NoError(t, budgets.Admit(ctx, claims[i]))
		}
		costs := usage.NewCostPGStore(testDB.Pool)

		var wg conc.WaitGroup
		for i, claim := range claims {
			wg.Go(func() {
				if i == len(claims)/2 {
					require.NoError(t, store.New(testDB.Pool).DeleteCostBudget(ctx, f.scope, budget.ID))
				}
				_, err := costs.RecordCostEvent(ctx, &usage.CostRecord{
					ProjectID: claim.ProjectID, RunID: claim.RunID, ComputeCostMicro: price, CreatedAt: time.Now(),
				}, "strait:cost_recorded:"+claim.RunID, "http")
				assert.NoError(t, err)
			})
		}
		wg.Wait()

		var counters, shards int
		require.NoError(t, testDB.Pool.QueryRow(ctx, `
			SELECT (SELECT COUNT(*) FROM cost_budget_counters WHERE budget_id = $1),
			       (SELECT COUNT(*) FROM cost_budget_counter_shards WHERE budget_id = $1)`, budget.ID).Scan(&counters, &shards))
		assert.Zero(t, counters)
		assert.Zero(t, shards, "no shard outlives its budget")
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
		claims := make([]usage.RunClaim, 0, 24)
		for range 12 {
			claims = append(claims, f.claim(t), other.claim(t))
		}

		var wg conc.WaitGroup
		for i, claim := range claims {
			wg.Go(func() {
				require.NoError(t, budgets.Admit(ctx, claim))
				switch i % 6 {
				case 0:
					settleRunPrice(ctx, t, claim, int64(100+i))
				case 1:
					requeue(t, claim)
				case 2:
					_, err := reportCost(ctx, t, budgets, claim, int64(7+i))
					require.NoError(t, err)
				case 3:
					settleRunPrice(ctx, t, claim, int64(100+i))
					settleRunPrice(ctx, t, claim, int64(100+i))
				case 4:
					_, err := testDB.Pool.Exec(ctx, `DELETE FROM runs WHERE id = $1`, claim.RunID)
					require.NoError(t, err)
				}
				if i%12 == 0 {
					// A dropped counter is seeded again while costs are still being written. Two
					// drops stay within the seeds one claim allows itself.
					require.NoError(t, dropCounter(ctx, org.ID))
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
