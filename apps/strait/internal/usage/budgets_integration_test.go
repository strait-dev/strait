//go:build integration

package usage_test

import (
	"errors"
	"sync/atomic"
	"testing"

	"github.com/sourcegraph/conc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
	"strait/internal/usage"
)

type budgetFixture struct {
	org     string
	project string
	scope   store.ProjectScope
	job     *domain.Job
}

func newBudgetFixture(t *testing.T) budgetFixture {
	t.Helper()
	org, project := newOrgProject(t)
	return budgetFixtureIn(t, org, project)
}

func budgetFixtureIn(t *testing.T, org, project string) budgetFixture {
	t.Helper()
	scope, err := store.NewProjectScope(project)
	require.NoError(t, err)
	job := testutil.MustCreateJob(t, t.Context(), store.New(testDB.Pool), &testutil.JobOpts{ProjectID: &project})
	return budgetFixture{org: org, project: project, scope: scope, job: job}
}

// claim creates a running run and returns the claim a worker would hold on it.
func (f budgetFixture) claim(t *testing.T) usage.RunClaim {
	t.Helper()
	status := domain.RunStateRunning
	run := testutil.MustCreateRun(t, t.Context(), store.New(testDB.Pool), f.job, &testutil.RunOpts{Status: &status})
	var generation int64
	require.NoError(t, testDB.Pool.QueryRow(t.Context(), `SELECT ready_generation FROM runs WHERE id = $1`, run.ID).Scan(&generation))
	return usage.RunClaim{ProjectID: f.project, JobID: f.job.ID, RunID: run.ID, Generation: generation, State: status}
}

func (f budgetFixture) projectBudget(t *testing.T, period domain.CostBudgetPeriod, limit int64, action domain.CostBudgetAction) domain.CostBudget {
	t.Helper()
	budget, err := store.New(testDB.Pool).UpsertCostBudget(t.Context(), f.scope, domain.CostBudget{
		Scope: domain.CostBudgetProject, Period: period, LimitMicroUSD: limit, OnBreach: action,
	})
	require.NoError(t, err)
	return budget
}

func runState(t *testing.T, runID string) string {
	t.Helper()
	var state string
	require.NoError(t, testDB.Pool.QueryRow(t.Context(), `SELECT state FROM runs WHERE id = $1`, runID).Scan(&state))
	return state
}

func newPGBudgets() *usage.Budgets {
	return usage.NewBudgets(usage.NewPGBudgetStore(store.New(testDB.Pool)), nil)
}

// TestBudgetsPostgres proves what the in-memory store cannot: decisions of concurrent
// claims, sums over the cost ledger, and a hold released once.
func TestBudgetsPostgres(t *testing.T) {
	ctx := t.Context()

	t.Run("USE-056 concurrent claims never reserve past a block budget", func(t *testing.T) {
		f := newBudgetFixture(t)
		f.projectBudget(t, domain.CostPeriodDay, 3*usage.HTTPCostPerRunMicrousd, domain.CostBudgetBlock)
		claims := make([]usage.RunClaim, 8)
		for i := range claims {
			claims[i] = f.claim(t)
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
		assert.EqualValues(t, 5, refused.Load())
	})

	t.Run("USE-128 an organization budget counts the spend of every project of the organization", func(t *testing.T) {
		first := newBudgetFixture(t)
		other := newProject()
		_, err := testDB.Pool.Exec(ctx, `INSERT INTO projects (id, org_id, name) VALUES ($1, org_id_of($2), 'second')`, other, first.org)
		require.NoError(t, err)
		second := budgetFixtureIn(t, first.org, other)

		orgScope, err := store.New(testDB.Pool).ResolveOrgScope(ctx, first.org)
		require.NoError(t, err)
		budgets := newPGBudgets()
		saved, err := budgets.SetOrgBudget(ctx, orgScope, domain.CostBudget{
			Period: domain.CostPeriodDay, LimitMicroUSD: 100, OnBreach: domain.CostBudgetBlock,
		})
		require.NoError(t, err)
		spent := first.claim(t)
		require.NoError(t, budgets.ChargeRun(ctx, spent, usage.RunCharge{Key: spent.RunID, ExecutionMode: "http", AmountMicroUSD: 100}))

		for _, f := range []budgetFixture{first, second} {
			err := budgets.Admit(ctx, f.claim(t))
			require.ErrorIs(t, err, usage.ErrBudgetExhausted)
			var be *usage.BudgetError
			require.ErrorAs(t, err, &be)
			assert.Equal(t, []string{saved.ID}, be.BudgetIDs)
		}
	})

	t.Run("USE-059 USE-071 a held run is released once however many sweeps run", func(t *testing.T) {
		f := newBudgetFixture(t)
		f.projectBudget(t, domain.CostPeriodDay, 0, domain.CostBudgetHold)
		budgets := newPGBudgets()
		claim := f.claim(t)
		require.ErrorIs(t, budgets.Admit(ctx, claim), usage.ErrBudgetHeld)
		require.Equal(t, "paused", runState(t, claim.RunID))
		f.projectBudget(t, domain.CostPeriodDay, 1000, domain.CostBudgetHold)

		var wg conc.WaitGroup
		for range 4 {
			wg.Go(func() {
				_, err := budgets.ReleaseHeld(ctx)
				assert.NoError(t, err)
			})
		}
		wg.Wait()

		assert.Equal(t, "queued", runState(t, claim.RunID))
		var generation int64
		require.NoError(t, testDB.Pool.QueryRow(ctx, `SELECT ready_generation FROM runs WHERE id = $1`, claim.RunID).Scan(&generation))
		assert.Equal(t, claim.Generation+1, generation, "queued exactly once")
		require.ErrorIs(t, budgets.Approve(ctx, f.scope, claim.RunID, "late", false), store.ErrCostHoldNotFound)
	})

	t.Run("USE-061 a run budget ends the run non_retryable and keeps its cost", func(t *testing.T) {
		f := newBudgetFixture(t)
		_, err := store.New(testDB.Pool).UpsertCostBudget(ctx, f.scope, domain.CostBudget{
			Scope: domain.CostBudgetJob, ScopeID: f.job.ID, Period: domain.CostPeriodRun,
			LimitMicroUSD: 50, OnBreach: domain.CostBudgetBlock,
		})
		require.NoError(t, err)
		claim := f.claim(t)

		err = newPGBudgets().ChargeRun(ctx, claim, usage.RunCharge{Key: claim.RunID + ":1", ExecutionMode: "http", AmountMicroUSD: 51})
		require.ErrorIs(t, err, usage.ErrBudgetExhausted)

		var state, reason string
		require.NoError(t, testDB.Pool.QueryRow(ctx, `SELECT state, failure_reason FROM runs WHERE id = $1`, claim.RunID).Scan(&state, &reason))
		assert.Equal(t, "dead_letter", state)
		assert.Equal(t, "non_retryable", reason)
		assert.EqualValues(t, 51, usedTotal(t, testDB.Pool, f.project, usage.MeterComputeCost))
	})
}
