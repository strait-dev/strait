//go:build integration

package usage_test

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/deadletter"
	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
	"strait/internal/testutil/tasks"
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

// claim claims a queued run, which opens its attempt, and returns the claim a worker would hold.
func (f budgetFixture) claim(t *testing.T) usage.RunClaim {
	t.Helper()
	q := store.New(testDB.Pool)
	queued := domain.RunStateQueued
	run := testutil.MustCreateRun(t, t.Context(), q, f.job, &testutil.RunOpts{Status: &queued})
	require.NoError(t, q.UpdateRunStatus(t.Context(), run.ID, domain.RunStateQueued, domain.RunStateRunning,
		map[string]any{"started_at": time.Now()}))
	var generation int64
	require.NoError(t, testDB.Pool.QueryRow(t.Context(), `SELECT ready_generation FROM runs WHERE id = $1`, run.ID).Scan(&generation))
	return usage.RunClaim{ProjectID: f.project, JobID: f.job.ID, RunID: run.ID, Generation: generation, State: domain.RunStateRunning}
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

// reportCost sends what the first attempt of the claimed run has cost so far.
func reportCost(ctx context.Context, t *testing.T, budgets *usage.Budgets, claim usage.RunClaim, total int64) (usage.CostReportResult, error) {
	t.Helper()
	scope, err := store.NewProjectScope(claim.ProjectID)
	require.NoError(t, err)
	var attempt int
	require.NoError(t, testDB.Pool.QueryRow(ctx, `SELECT attempt FROM runs WHERE id = $1`, claim.RunID).Scan(&attempt))
	return budgets.ReportRunCost(ctx, scope, usage.CostReport{RunID: claim.RunID, Attempt: attempt, Claim: claim.Generation, TotalMicroUSD: total})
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
		wg := tasks.New(t)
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
		_, err = reportCost(ctx, t, budgets, spent, 100)
		require.NoError(t, err)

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

		wg := tasks.New(t)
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
		assert.Equal(t, claim.Generation+2, generation, "the hold released the claim and the run was queued exactly once")
		require.ErrorIs(t, budgets.Approve(ctx, f.scope, claim.RunID, usage.BudgetApprover{ID: "late", Project: true}), store.ErrCostHoldNotFound)
	})

	t.Run("USE-210 sweeps at once keep a held run paused while its budget has no room", func(t *testing.T) {
		f := newBudgetFixture(t)
		f.projectBudget(t, domain.CostPeriodDay, 0, domain.CostBudgetHold)
		budgets := newPGBudgets()
		claim := f.claim(t)
		require.ErrorIs(t, budgets.Admit(ctx, claim), usage.ErrBudgetHeld)

		wg := tasks.New(t)
		for range 4 {
			wg.Go(func() {
				_, err := budgets.ReleaseHeld(ctx)
				assert.NoError(t, err)
			})
		}
		wg.Wait()

		assert.Equal(t, "paused", runState(t, claim.RunID))
		holds, err := store.New(testDB.Pool).ListCostHolds(ctx, f.scope, 10)
		require.NoError(t, err)
		require.Len(t, holds, 1, "the hold a person can approve stays open")
		assert.Equal(t, claim.RunID, holds[0].RunID)
	})

	t.Run("USE-061 a run budget ends the run non_retryable and keeps its cost", func(t *testing.T) {
		f := newBudgetFixture(t)
		_, err := store.New(testDB.Pool).UpsertCostBudget(ctx, f.scope, domain.CostBudget{
			Scope: domain.CostBudgetJob, ScopeID: f.job.ID, Period: domain.CostPeriodRun,
			LimitMicroUSD: 50, OnBreach: domain.CostBudgetBlock,
		})
		require.NoError(t, err)
		claim := f.claim(t)

		_, err = reportCost(ctx, t, newPGBudgets(), claim, 51)
		require.ErrorIs(t, err, usage.ErrBudgetExhausted)

		var state, reason string
		require.NoError(t, testDB.Pool.QueryRow(ctx, `SELECT state, failure_reason FROM runs WHERE id = $1`, claim.RunID).Scan(&state, &reason))
		assert.Equal(t, "dead_letter", state)
		assert.Equal(t, "non_retryable", reason)
		assert.EqualValues(t, 51, usedTotal(t, testDB.Pool, f.project, usage.MeterReportedCost))
		assert.Zero(t, usedTotal(t, testDB.Pool, f.project, usage.MeterTokenCost), "a priced meter never holds reported cost")
		assert.Zero(t, usedTotal(t, testDB.Pool, f.project, usage.MeterComputeCost))
	})

	// recorded returns the ledger rows of the run's compute cost, which a run may hold next to the
	// cost it reported itself, and the debts it still owes.
	recorded := func(t *testing.T, runID string) (rows, owed int) {
		t.Helper()
		require.NoError(t, testDB.Pool.QueryRow(ctx, `SELECT
			(SELECT count(*) FROM billing_cost_events WHERE idempotency_key = $2),
			(SELECT count(*) FROM run_cost_owed WHERE run_id = $1)`, runID, "strait:cost_recorded:"+runID).Scan(&rows, &owed))
		return rows, owed
	}
	// sweep makes the debt old enough for the sweep and records it.
	sweep := func(t *testing.T, runID string) {
		t.Helper()
		_, err := testDB.Pool.Exec(ctx, `UPDATE run_cost_owed SET owed_at = now() - interval '5 minutes' WHERE run_id = $1`, runID)
		require.NoError(t, err)
		_, err = usage.NewRunCostRecorder(usage.NewCostPGStore(testDB.Pool), nil, nil).SweepOwed(ctx)
		require.NoError(t, err)
	}

	t.Run("RUNS-146 a run the budget stops during its call is charged once", func(t *testing.T) {
		f := newBudgetFixture(t)
		_, err := store.New(testDB.Pool).UpsertCostBudget(ctx, f.scope, domain.CostBudget{
			Scope: domain.CostBudgetJob, ScopeID: f.job.ID, Period: domain.CostPeriodRun,
			LimitMicroUSD: 50, OnBreach: domain.CostBudgetBlock,
		})
		require.NoError(t, err)
		claim := f.claim(t)
		testutil.MustRecordCall(t, ctx, store.New(testDB.Pool), &domain.JobRun{ID: claim.RunID, ProjectID: claim.ProjectID})

		_, err = reportCost(ctx, t, newPGBudgets(), claim, 51)
		require.ErrorIs(t, err, usage.ErrBudgetExhausted)
		require.Equal(t, "dead_letter", runState(t, claim.RunID))

		rows, owed := recorded(t, claim.RunID)
		assert.Zero(t, rows, "a run under a budget owes its cost")
		assert.Equal(t, 1, owed)

		sweep(t, claim.RunID)
		sweep(t, claim.RunID)

		rows, owed = recorded(t, claim.RunID)
		assert.Equal(t, 1, rows)
		assert.Zero(t, owed)
		assert.Equal(t, usage.HTTPCostPerRunMicrousd, usedTotal(t, testDB.Pool, f.project, usage.MeterComputeCost))
	})

	t.Run("RUNS-146 a run held at its claim and then canceled is not charged", func(t *testing.T) {
		f := newBudgetFixture(t)
		f.projectBudget(t, domain.CostPeriodDay, 0, domain.CostBudgetHold)
		claim := f.claim(t)
		require.ErrorIs(t, newPGBudgets().Admit(ctx, claim), usage.ErrBudgetHeld)

		require.NoError(t, store.New(testDB.Pool).UpdateRunStatus(ctx, claim.RunID,
			domain.RunStatePaused, domain.RunStateCanceled, map[string]any{"finished_at": time.Now()}))

		rows, owed := recorded(t, claim.RunID)
		assert.Zero(t, rows)
		assert.Zero(t, owed)
	})

	t.Run("RUNS-142 a stop under DropOldest hides what it overflows in its own transaction", func(t *testing.T) {
		f := newBudgetFixture(t)
		_, err := store.New(testDB.Pool).UpsertCostBudget(ctx, f.scope, domain.CostBudget{
			Scope: domain.CostBudgetJob, ScopeID: f.job.ID, Period: domain.CostPeriodRun,
			LimitMicroUSD: 50, OnBreach: domain.CostBudgetBlock,
		})
		require.NoError(t, err)
		budgets := newPGBudgets().WithDeadLetterCap(deadletter.NewCap(
			store.New(testDB.Pool), deadletter.Limits{MaxPerJob: 1, Policy: deadletter.DropOldest}, nil))
		first, second := f.claim(t), f.claim(t)

		for _, claim := range []usage.RunClaim{first, second} {
			_, err = reportCost(ctx, t, budgets, claim, 51)
			require.ErrorIs(t, err, usage.ErrBudgetExhausted)
		}

		var visible, hidden int
		require.NoError(t, testDB.Pool.QueryRow(ctx, `
			SELECT count(*) FILTER (WHERE visible_until IS NULL), count(*) FILTER (WHERE visible_until IS NOT NULL)
			FROM runs WHERE project_id = $1 AND state = 'dead_letter'`, f.project).Scan(&visible, &hidden))
		assert.Equal(t, 1, visible, "the queue is at its cap of one")
		assert.Equal(t, 1, hidden, "the oldest dead letter was hidden by the second stop")
		assert.Equal(t, "dead_letter", runState(t, first.RunID))
		assert.Equal(t, "dead_letter", runState(t, second.RunID))
	})

	t.Run("USE-061 concurrent reports of one run record its largest total once", func(t *testing.T) {
		f := newBudgetFixture(t)
		claim := f.claim(t)
		budgets := newPGBudgets()

		wg := tasks.New(t)
		for _, total := range []int64{10, 40, 20, 40, 30, 40, 5, 25} {
			wg.Go(func() {
				_, err := reportCost(ctx, t, budgets, claim, total)
				assert.NoError(t, err)
			})
		}
		wg.Wait()

		assert.EqualValues(t, 40, usedTotal(t, testDB.Pool, f.project, usage.MeterReportedCost))
	})

	t.Run("USE-061 the project's reported cost cap is stored and refuses a report past it", func(t *testing.T) {
		f := newBudgetFixture(t)
		q := store.New(testDB.Pool)
		settings, err := q.GetProjectSettings(ctx, f.scope)
		require.NoError(t, err)
		require.Equal(t, domain.DefaultMaxReportedCostPerRunMicroUSD, settings.MaxReportedCostPerRunMicroUSD)
		limit := int64(75)
		require.NoError(t, q.UpdateProjectSettings(ctx, f.scope, domain.ProjectSettingsPatch{MaxReportedCostPerRunMicroUSD: &limit}))
		claim := f.claim(t)

		_, err = reportCost(ctx, t, newPGBudgets(), claim, 76)

		require.ErrorIs(t, err, usage.ErrRunCostCapExceeded)
		assert.Zero(t, usedTotal(t, testDB.Pool, f.project, usage.MeterReportedCost))
		_, err = reportCost(ctx, t, newPGBudgets(), claim, 75)
		require.NoError(t, err)
		settings, err = q.GetProjectSettings(ctx, f.scope)
		require.NoError(t, err)
		assert.Equal(t, limit, settings.MaxReportedCostPerRunMicroUSD)
		assert.Equal(t, domain.DefaultRunRetentionDays, settings.RetentionRunsDays, "the other settings keep their defaults")
	})

	t.Run("USE-061 a run held mid-run is paused with a hold and released when the limit is raised", func(t *testing.T) {
		f := newBudgetFixture(t)
		perRun := domain.CostBudget{
			Scope: domain.CostBudgetJob, ScopeID: f.job.ID, Period: domain.CostPeriodRun,
			LimitMicroUSD: 50, OnBreach: domain.CostBudgetHold,
		}
		_, err := store.New(testDB.Pool).UpsertCostBudget(ctx, f.scope, perRun)
		require.NoError(t, err)
		claim := f.claim(t)
		budgets := newPGBudgets()

		_, err = reportCost(ctx, t, budgets, claim, 51)
		require.ErrorIs(t, err, usage.ErrBudgetHeld)
		require.Equal(t, "paused", runState(t, claim.RunID))
		holds, err := budgets.ListHolds(ctx, f.scope)
		require.NoError(t, err)
		require.Len(t, holds, 1)

		perRun.LimitMicroUSD = 500
		_, err = store.New(testDB.Pool).UpsertCostBudget(ctx, f.scope, perRun)
		require.NoError(t, err)
		_, err = budgets.ReleaseHeld(ctx)
		require.NoError(t, err)

		assert.Equal(t, "queued", runState(t, claim.RunID))
		_, err = reportCost(ctx, t, budgets, claim, 60)
		require.ErrorIs(t, err, store.ErrRunConflict, "the held execution is over once the run is queued again")
	})

	t.Run("USE-061 a holder paused by a hold keeps reporting one total", func(t *testing.T) {
		f := newBudgetFixture(t)
		_, err := store.New(testDB.Pool).UpsertCostBudget(ctx, f.scope, domain.CostBudget{
			Scope: domain.CostBudgetJob, ScopeID: f.job.ID, Period: domain.CostPeriodRun,
			LimitMicroUSD: 50, OnBreach: domain.CostBudgetHold,
		})
		require.NoError(t, err)
		claim := f.claim(t)
		budgets := newPGBudgets()
		_, err = reportCost(ctx, t, budgets, claim, 51)
		require.ErrorIs(t, err, usage.ErrBudgetHeld)

		result, err := reportCost(ctx, t, budgets, claim, 60)
		require.ErrorIs(t, err, usage.ErrBudgetHeld)

		assert.EqualValues(t, 60, result.RunMicroUSD, "a total, not an increment")
		assert.EqualValues(t, 60, usedTotal(t, testDB.Pool, f.project, usage.MeterReportedCost))
	})

	t.Run("ACC-089 a claim the run has moved past records nothing", func(t *testing.T) {
		f := newBudgetFixture(t)
		claim := f.claim(t)
		q := store.New(testDB.Pool)
		require.NoError(t, q.UpdateRunStatus(ctx, claim.RunID, domain.RunStateRunning, domain.RunStateQueued, nil))
		require.NoError(t, q.UpdateRunStatus(ctx, claim.RunID, domain.RunStateQueued, domain.RunStateRunning, nil))

		_, err := reportCost(ctx, t, newPGBudgets(), claim, 10)

		require.ErrorIs(t, err, store.ErrRunConflict)
		assert.Zero(t, usedTotal(t, testDB.Pool, f.project, usage.MeterReportedCost))
	})

	t.Run("USE-061 the hourly cost stats keep reported cost apart from the run price", func(t *testing.T) {
		f := newBudgetFixture(t)
		claim := f.claim(t)
		_, err := reportCost(ctx, t, newPGBudgets(), claim, 300)
		require.NoError(t, err)
		recorder := usage.NewRunCostRecorder(usage.NewCostPGStore(testDB.Pool), nil, nil)
		require.NoError(t, recorder.RecordRunCost(ctx, f.project, claim.RunID, false))
		hour := time.Now().UTC().Truncate(time.Hour)
		require.NoError(t, store.New(testDB.Pool).AggregateCostStatsHourly(ctx, hour))

		var tokens, compute, runs, reported int64
		require.NoError(t, testDB.Pool.QueryRow(ctx, `
			SELECT usage_cost_microusd, compute_cost_microusd, run_count, reported_cost_microusd
			FROM cost_stats_hourly WHERE project_id = $1 AND hour = $2`, f.project, hour).Scan(&tokens, &compute, &runs, &reported))
		assert.EqualValues(t, 300, reported)
		assert.Zero(t, tokens)
		assert.Equal(t, usage.HTTPCostPerRunMicrousd, compute)
		assert.EqualValues(t, 1, runs)

		q := store.New(testDB.Pool)
		for name, window := range map[string]time.Duration{"a day": 24 * time.Hour, "longer": 48 * time.Hour} {
			analytics, err := q.GetCostAnalyticsScoped(ctx, testutil.AccessProjectScope(f.project), hour.Add(time.Hour-window), hour.Add(time.Hour))
			require.NoError(t, err)
			assert.EqualValues(t, 300, analytics.ReportedCostMicrousd, name)
			assert.Equal(t, usage.HTTPCostPerRunMicrousd, analytics.TotalSpendMicrousd, name)
		}
		for name, window := range map[string]time.Duration{"hourly": 24 * time.Hour, "daily": 48 * time.Hour} {
			trends, err := q.GetCostTrendsScoped(ctx, testutil.AccessProjectScope(f.project), hour.Add(time.Hour-window), hour.Add(time.Hour))
			require.NoError(t, err)
			var reportedInTrend, spendInTrend int64
			for _, point := range trends {
				reportedInTrend += point.ReportedCostMicrousd
				spendInTrend += point.SpendMicrousd
			}
			assert.EqualValues(t, 300, reportedInTrend, name)
			assert.LessOrEqual(t, spendInTrend, usage.HTTPCostPerRunMicrousd, name)
		}
		points, err := q.GetReportedCostByPeriod(ctx, f.scope, hour, hour.Add(time.Hour), false)
		require.NoError(t, err)
		require.Len(t, points, 1)
		assert.True(t, points[0].Period.Equal(hour))
		assert.EqualValues(t, 300, points[0].MicroUSD)
		other := newBudgetFixture(t)
		points, err = q.GetReportedCostByPeriod(ctx, other.scope, hour, hour.Add(time.Hour), true)
		require.NoError(t, err)
		assert.Empty(t, points, "another project reads none of it")
	})
}
