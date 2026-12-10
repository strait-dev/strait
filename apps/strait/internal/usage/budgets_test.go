package usage

import (
	"context"
	"errors"
	"math"
	"strings"
	"testing"
	"time"

	"strait/internal/deadletter"
	"strait/internal/domain"
	"strait/internal/store"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type fakeEstimator struct {
	est *domain.JobCostEstimate
	err error
}

func (f fakeEstimator) GetJobCostEstimate(context.Context, string) (*domain.JobCostEstimate, error) {
	return f.est, f.err
}

func history(average int64) fakeEstimator {
	return fakeEstimator{est: &domain.JobCostEstimate{AvgCostMicrousd: average, SampleCount: 30}}
}

func projectBudget(id string, period domain.CostBudgetPeriod, limit int64, action domain.CostBudgetAction) domain.CostBudget {
	return domain.CostBudget{ID: id, ProjectID: "proj-1", Scope: domain.CostBudgetProject, Period: period, LimitMicroUSD: limit, OnBreach: action}
}

func jobBudget(id string, period domain.CostBudgetPeriod, limit int64, action domain.CostBudgetAction) domain.CostBudget {
	b := projectBudget(id, period, limit, action)
	b.Scope, b.ScopeID = domain.CostBudgetJob, "job-1"
	return b
}

func orgBudget(id string, period domain.CostBudgetPeriod, limit int64, action domain.CostBudgetAction) domain.CostBudget {
	return domain.CostBudget{ID: id, OrganizationID: "org-1", Scope: domain.CostBudgetOrganization, Period: period, LimitMicroUSD: limit, OnBreach: action}
}

func newTestBudgets(data *fakeBudgetData, at time.Time) *Budgets {
	b := NewBudgets(data, nil)
	b.now = func() time.Time { return at }
	return b
}

var budgetNow = time.Date(2026, time.December, 10, 12, 0, 0, 0, time.UTC)

func budgetError(t *testing.T, err error) *BudgetError {
	t.Helper()
	var be *BudgetError
	require.ErrorAs(t, err, &be)
	return be
}

func TestBudgetAdmission_Limits(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	t.Run("USE-055 a project with no budget is admitted without a check or a reservation", func(t *testing.T) {
		t.Parallel()
		data := newFakeBudgetData()
		require.NoError(t, newTestBudgets(data, budgetNow).Admit(ctx, data.claim("run-1")))
		assert.Empty(t, data.queries)
		assert.Empty(t, data.reservations)
	})

	t.Run("USE-056 a block budget admits one microusd under and refuses at and over the limit", func(t *testing.T) {
		t.Parallel()
		for spent, refused := range map[int64]bool{999: false, 1000: true, 1001: true} {
			data := newFakeBudgetData(projectBudget("b1", domain.CostPeriodMonth, 1000, domain.CostBudgetBlock)).spends(spent)
			err := newTestBudgets(data, budgetNow).Admit(ctx, data.claim("run-1"))
			if !refused {
				require.NoError(t, err, "spent %d", spent)
				assert.Equal(t, HTTPCostPerRunMicrousd, data.reservations["run-1"].AmountMicroUSD)
				continue
			}
			require.ErrorIs(t, err, ErrBudgetExhausted, "spent %d", spent)
			be := budgetError(t, err)
			assert.Equal(t, ReasonBudgetReached, be.Reason)
			assert.Equal(t, []string{"b1"}, be.BudgetIDs)
			assert.EqualValues(t, 1000, be.LimitMicro)
			assert.Equal(t, spent, be.SpendMicro)
			assert.Empty(t, data.reservations, "a refused run reserves nothing")
			assert.Equal(t, domain.RunStateRunning, data.state("run-1"), "the executor ends a refused run")
		}
	})

	t.Run("USE-056 what claimed runs have reserved counts against the limit", func(t *testing.T) {
		t.Parallel()
		data := newFakeBudgetData(projectBudget("b1", domain.CostPeriodDay, 30, domain.CostBudgetBlock))
		budgets := newTestBudgets(data, budgetNow)
		require.NoError(t, budgets.Admit(ctx, data.claim("run-1")))
		require.NoError(t, budgets.Admit(ctx, data.claim("run-2")), "10 of 30 are left")
		require.ErrorIs(t, budgets.Admit(ctx, data.claim("run-3")), ErrBudgetExhausted)
	})

	t.Run("USE-057 a block budget of zero refuses any run", func(t *testing.T) {
		t.Parallel()
		data := newFakeBudgetData(projectBudget("b1", domain.CostPeriodMonth, 0, domain.CostBudgetBlock))
		require.ErrorIs(t, newTestBudgets(data, budgetNow).Admit(ctx, data.claim("run-1")), ErrBudgetExhausted)
	})

	t.Run("USE-058 a warn budget admits over the limit and announces once per period", func(t *testing.T) {
		t.Parallel()
		_, rdb := newMiniredisClient(t)
		sink := &thresholdSink{}
		data := newFakeBudgetData(projectBudget("b1", domain.CostPeriodMonth, 1000, domain.CostBudgetWarn)).spends(1200)
		budgets := newTestBudgets(data, budgetNow).WithThresholds(NewThresholdNotifier(rdb, sink.record, nil))

		require.NoError(t, budgets.Admit(ctx, data.claim("run-1")))
		require.NoError(t, budgets.Admit(ctx, data.claim("run-2")))

		assert.Len(t, data.breaches, 1)
		assert.Len(t, data.reservations, 2)
		assert.Equal(t, []int{100}, sink.percents())
		assert.Equal(t, "2026-12", sink.events[0].Period)
	})

	t.Run("USE-069 a blocking budget reports the crossing and an organization budget never does", func(t *testing.T) {
		t.Parallel()
		_, rdb := newMiniredisClient(t)
		sink := &thresholdSink{}
		data := newFakeBudgetData(
			projectBudget("b1", domain.CostPeriodDay, 1000, domain.CostBudgetBlock),
			orgBudget("o1", domain.CostPeriodDay, 1000, domain.CostBudgetBlock),
		).spends(1000)
		budgets := newTestBudgets(data, budgetNow).WithThresholds(NewThresholdNotifier(rdb, sink.record, nil))

		require.ErrorIs(t, budgets.Admit(ctx, data.claim("run-1")), ErrBudgetExhausted)

		assert.Equal(t, []int{100}, sink.percents())
		assert.Equal(t, "2026-12-10", sink.events[0].Period)
		assert.Equal(t, "project_budget", sink.events[0].Metric)
	})
}

func TestBudgetAdmission_Failures(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	down := errors.New("database is down")
	block := projectBudget("b1", domain.CostPeriodMonth, 1000, domain.CostBudgetBlock)
	warn := projectBudget("b2", domain.CostPeriodMonth, 1000, domain.CostBudgetWarn)

	for name, broken := range map[string]func(*fakeBudgetData){
		"USE-066 a spend read failure fails closed":  func(f *fakeBudgetData) { f.useErr = down },
		"USE-066 a transaction failure fails closed": func(f *fakeBudgetData) { f.txErr = down },
		"USE-066 an unknown timezone fails closed":   func(f *fakeBudgetData) { f.set.ProjectTimezone = "Mars/Olympus" },
		"USE-066 a budget read failure fails closed": func(f *fakeBudgetData) { f.setErr = down },
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			data := newFakeBudgetData(block)
			broken(data)
			require.ErrorIs(t, newTestBudgets(data, budgetNow).Admit(ctx, data.claim("run-1")), ErrServiceDegraded)
		})
	}

	t.Run("USE-066 a spend read failure does not stop a run that only warn budgets apply to", func(t *testing.T) {
		t.Parallel()
		data := newFakeBudgetData(warn)
		data.useErr = down
		require.NoError(t, newTestBudgets(data, budgetNow).Admit(ctx, data.claim("run-1")))
	})
}

func TestBudgetAdmission_Estimate(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	admit := func(action domain.CostBudgetAction, spent int64, est fakeEstimator) (*fakeBudgetData, error) {
		data := newFakeBudgetData(projectBudget("b1", domain.CostPeriodMonth, 1000, action)).spends(spent)
		return data, newTestBudgets(data, budgetNow).WithEstimator(est).Admit(ctx, data.claim("run-1"))
	}

	t.Run("USE-068 a job with no history is admitted whatever the placeholder says", func(t *testing.T) {
		t.Parallel()
		_, err := admit(domain.CostBudgetBlock, 990, fakeEstimator{est: &domain.JobCostEstimate{AvgCostMicrousd: 5000}})
		require.NoError(t, err)
	})

	t.Run("USE-068 an estimate over what is left blocks with the estimate reason", func(t *testing.T) {
		t.Parallel()
		_, err := admit(domain.CostBudgetBlock, 900, history(150))
		require.ErrorIs(t, err, ErrBudgetExhausted)
		assert.Equal(t, ReasonRunEstimateExceedsBudget, budgetError(t, err).Reason)
	})

	t.Run("USE-068 an estimate over what is left holds under a hold budget", func(t *testing.T) {
		t.Parallel()
		data, err := admit(domain.CostBudgetHold, 900, history(150))
		require.ErrorIs(t, err, ErrBudgetHeld)
		assert.Equal(t, domain.RunStatePaused, data.state("run-1"))
	})

	t.Run("USE-068 an estimate that lands exactly on the limit is admitted and reserved", func(t *testing.T) {
		t.Parallel()
		data, err := admit(domain.CostBudgetBlock, 900, history(100))
		require.NoError(t, err)
		assert.EqualValues(t, 100, data.reservations["run-1"].AmountMicroUSD)
	})

	t.Run("USE-068 a warn budget never stops or announces on an estimate", func(t *testing.T) {
		t.Parallel()
		data, err := admit(domain.CostBudgetWarn, 900, history(5000))
		require.NoError(t, err)
		assert.Empty(t, data.breaches)
	})

	t.Run("USE-068 an unreadable estimate leaves the spend check", func(t *testing.T) {
		t.Parallel()
		_, err := admit(domain.CostBudgetBlock, 900, fakeEstimator{err: errors.New("clickhouse down")})
		require.NoError(t, err)
	})

	t.Run("USE-068 a huge estimate does not overflow the sum", func(t *testing.T) {
		t.Parallel()
		_, err := admit(domain.CostBudgetBlock, 900, history(math.MaxInt64))
		require.ErrorIs(t, err, ErrBudgetExhausted)
	})
}

func TestBudgetHolds(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	scope, err := store.NewProjectScope("proj-1")
	require.NoError(t, err)

	held := func(t *testing.T) (*Budgets, *fakeBudgetData) {
		t.Helper()
		data := newFakeBudgetData(projectBudget("b1", domain.CostPeriodDay, 100, domain.CostBudgetHold)).spends(100)
		budgets := newTestBudgets(data, budgetNow)
		require.ErrorIs(t, budgets.Admit(ctx, data.claim("run-1")), ErrBudgetHeld)
		require.Equal(t, domain.RunStatePaused, data.state("run-1"))
		return budgets, data
	}

	t.Run("RUNS-146 a run held at its claim is recorded as not having called", func(t *testing.T) {
		t.Parallel()
		_, data := held(t)
		assert.Equal(t, 1, data.runs["run-1"].uncalled)
	})

	t.Run("USE-059 a held run stays held while the budget has no room", func(t *testing.T) {
		t.Parallel()
		budgets, data := held(t)
		released, err := budgets.ReleaseHeld(ctx)
		require.NoError(t, err)
		assert.Zero(t, released)
		assert.Equal(t, domain.RunStatePaused, data.state("run-1"))
		assert.True(t, data.holds["run-1"].open)
	})

	t.Run("USE-059 USE-071 raising the budget queues the held run once", func(t *testing.T) {
		t.Parallel()
		budgets, data := held(t)
		data.set.Budgets[0].LimitMicroUSD = 1000

		released, err := budgets.ReleaseHeld(ctx)
		require.NoError(t, err)
		assert.Equal(t, 1, released)
		released, err = budgets.ReleaseHeld(ctx)
		require.NoError(t, err)
		assert.Zero(t, released)

		assert.Equal(t, domain.RunStateQueued, data.state("run-1"))
		assert.EqualValues(t, 3, data.runs["run-1"].generation, "paused once and queued once")
		assert.EqualValues(t, 3, data.reservations["run-1"].ClaimGeneration, "the next claim's cost is reserved")
	})

	t.Run("USE-059 a new period releases a held run", func(t *testing.T) {
		t.Parallel()
		data := newFakeBudgetData(projectBudget("b1", domain.CostPeriodDay, 100, domain.CostBudgetHold))
		data.charges["k"] = domain.CostCharge{Key: "k", AmountMicroUSD: 100, At: budgetNow}
		budgets := newTestBudgets(data, budgetNow)
		require.ErrorIs(t, budgets.Admit(ctx, data.claim("run-1")), ErrBudgetHeld)

		budgets.now = func() time.Time { return budgetNow.AddDate(0, 0, 1) }
		released, err := budgets.ReleaseHeld(ctx)
		require.NoError(t, err)
		assert.Equal(t, 1, released)
	})

	t.Run("USE-059 USE-071 approving queues the run once and its next claim passes the budget", func(t *testing.T) {
		t.Parallel()
		budgets, data := held(t)

		require.NoError(t, budgets.Approve(ctx, scope, "run-1", projectApprover("user-1")))
		require.ErrorIs(t, budgets.Approve(ctx, scope, "run-1", projectApprover("user-1")), store.ErrCostHoldNotFound)
		assert.Equal(t, domain.RunStateQueued, data.state("run-1"))
		assert.Equal(t, "user-1", data.holds["run-1"].releasedBy)

		data.runs["run-1"].state = domain.RunStateRunning
		claim := RunClaim{ProjectID: "proj-1", JobID: "job-1", RunID: "run-1", Generation: 2, State: domain.RunStateRunning}
		require.NoError(t, budgets.Admit(ctx, claim))
	})

	t.Run("USE-059 an approval does not pass a budget that blocks", func(t *testing.T) {
		t.Parallel()
		budgets, data := held(t)
		require.NoError(t, budgets.Approve(ctx, scope, "run-1", projectApprover("user-1")))
		data.set.Budgets[0].OnBreach = domain.CostBudgetBlock
		data.runs["run-1"].state = domain.RunStateRunning
		claim := RunClaim{ProjectID: "proj-1", JobID: "job-1", RunID: "run-1", Generation: 2, State: domain.RunStateRunning}
		require.ErrorIs(t, budgets.Admit(ctx, claim), ErrBudgetExhausted)
	})

	t.Run("USE-059 a run that left paused has its hold closed and is not queued", func(t *testing.T) {
		t.Parallel()
		budgets, data := held(t)
		data.runs["run-1"].state = domain.RunStateCanceled
		require.ErrorIs(t, budgets.Approve(ctx, scope, "run-1", projectApprover("user-1")), ErrBudgetHoldNotPaused)

		released, err := budgets.ReleaseHeld(ctx)
		require.NoError(t, err)
		assert.Zero(t, released)
		assert.False(t, data.holds["run-1"].open)
		assert.Equal(t, domain.RunStateCanceled, data.state("run-1"))
	})

	t.Run("USE-130 a project approver does not pass an organization budget that only warned", func(t *testing.T) {
		t.Parallel()
		data := newFakeBudgetData(
			projectBudget("p1", domain.CostPeriodDay, 100, domain.CostBudgetHold),
			orgBudget("o1", domain.CostPeriodDay, 100, domain.CostBudgetWarn),
		).spends(100)
		budgets := newTestBudgets(data, budgetNow)
		require.ErrorIs(t, budgets.Admit(ctx, data.claim("run-1")), ErrBudgetHeld)

		require.NoError(t, budgets.Approve(ctx, scope, "run-1", projectApprover("user-1")))
		assert.Equal(t, []string{"p1"}, data.holds["run-1"].ApprovedBudgetIDs)
	})

	t.Run("USE-130 an approver for the organization alone releases an organization hold", func(t *testing.T) {
		t.Parallel()
		data := newFakeBudgetData(orgBudget("o1", domain.CostPeriodDay, 100, domain.CostBudgetHold)).spends(100)
		budgets := newTestBudgets(data, budgetNow)
		require.ErrorIs(t, budgets.Admit(ctx, data.claim("run-1")), ErrBudgetHeld)

		require.NoError(t, budgets.Approve(ctx, scope, "run-1", BudgetApprover{ID: "owner", Organization: true}))
		assert.Equal(t, domain.RunStateQueued, data.state("run-1"))
		assert.Equal(t, "owner", data.holds["run-1"].releasedBy)
		assert.Equal(t, []string{"o1"}, data.holds["run-1"].ApprovedBudgetIDs)
	})

	t.Run("USE-130 an approver for the organization alone passes no project budget", func(t *testing.T) {
		t.Parallel()
		for name, set := range map[string][]domain.CostBudget{
			"a project hold":                {projectBudget("p1", domain.CostPeriodDay, 100, domain.CostBudgetHold)},
			"a project hold with a warning": {projectBudget("p1", domain.CostPeriodDay, 100, domain.CostBudgetHold), orgBudget("o1", domain.CostPeriodDay, 100, domain.CostBudgetWarn)},
			"both holding":                  {projectBudget("p1", domain.CostPeriodDay, 100, domain.CostBudgetHold), orgBudget("o1", domain.CostPeriodDay, 100, domain.CostBudgetHold)},
		} {
			data := newFakeBudgetData(set...).spends(100)
			budgets := newTestBudgets(data, budgetNow)
			require.ErrorIs(t, budgets.Admit(ctx, data.claim("run-1")), ErrBudgetHeld, name)

			err := budgets.Approve(ctx, scope, "run-1", BudgetApprover{ID: "owner", Organization: true})

			require.ErrorIs(t, err, ErrBudgetApprovalForbidden, name)
			assert.Equal(t, domain.RunStatePaused, data.state("run-1"), name)
		}
	})

	t.Run("USE-130 an approver for the organization alone does not release a hold the organization no longer has", func(t *testing.T) {
		t.Parallel()
		data := newFakeBudgetData(projectBudget("p1", domain.CostPeriodDay, 100, domain.CostBudgetHold)).spends(100)
		budgets := newTestBudgets(data, budgetNow)
		require.ErrorIs(t, budgets.Admit(ctx, data.claim("run-1")), ErrBudgetHeld)
		data.set.Budgets[0].OnBreach = domain.CostBudgetWarn

		err := budgets.Approve(ctx, scope, "run-1", BudgetApprover{ID: "owner", Organization: true})

		require.ErrorIs(t, err, ErrBudgetApprovalForbidden)
		assert.Equal(t, domain.RunStatePaused, data.state("run-1"))
	})

	t.Run("USE-130 a hold by an organization budget needs an organization approver", func(t *testing.T) {
		t.Parallel()
		data := newFakeBudgetData(orgBudget("o1", domain.CostPeriodDay, 100, domain.CostBudgetHold)).spends(100)
		budgets := newTestBudgets(data, budgetNow)
		require.ErrorIs(t, budgets.Admit(ctx, data.claim("run-1")), ErrBudgetHeld)

		require.ErrorIs(t, budgets.Approve(ctx, scope, "run-1", projectApprover("user-1")), ErrBudgetApprovalForbidden)
		assert.Equal(t, domain.RunStatePaused, data.state("run-1"))
		require.NoError(t, budgets.Approve(ctx, scope, "run-1", BudgetApprover{ID: "org-key", Project: true, Organization: true}))
		assert.Equal(t, domain.RunStateQueued, data.state("run-1"))
	})
}

func TestBudgetDefinitions(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	scope, err := store.NewProjectScope("proj-1")
	require.NoError(t, err)
	org, err := store.NewOrgScope("org-1")
	require.NoError(t, err)
	valid := domain.CostBudget{Period: domain.CostPeriodDay, LimitMicroUSD: 10, OnBreach: domain.CostBudgetHold}

	for name, change := range map[string]func(*domain.CostBudget){
		"USE-060 an unknown on_breach is rejected":             func(b *domain.CostBudget) { b.OnBreach = "notify" },
		"USE-060 an empty on_breach is rejected":               func(b *domain.CostBudget) { b.OnBreach = "" },
		"USE-060 a negative limit is rejected":                 func(b *domain.CostBudget) { b.LimitMicroUSD = -1 },
		"USE-060 an unknown period is rejected":                func(b *domain.CostBudget) { b.Period = "week" },
		"USE-060 an agent budget is rejected":                  func(b *domain.CostBudget) { b.Scope = domain.CostBudgetAgent },
		"USE-060 a job budget without a job is rejected":       func(b *domain.CostBudget) { b.Scope = domain.CostBudgetJob },
		"USE-060 a project budget with a scope_id is rejected": func(b *domain.CostBudget) { b.ScopeID = "job-1" },
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			data := newFakeBudgetData()
			budget := valid
			change(&budget)
			_, err := newTestBudgets(data, budgetNow).SetProjectBudget(ctx, scope, budget)
			require.ErrorIs(t, err, ErrBudgetInvalid)
			assert.Empty(t, data.saved)
		})
	}

	t.Run("USE-060 the same rules hold for organization budgets and timezones", func(t *testing.T) {
		t.Parallel()
		data := newFakeBudgetData()
		budgets := newTestBudgets(data, budgetNow)
		bad := valid
		bad.OnBreach = "reject"
		_, err := budgets.SetOrgBudget(ctx, org, bad)
		require.ErrorIs(t, err, ErrBudgetInvalid)
		for _, timezone := range []string{"", "Local", "Mars/Olympus"} {
			require.ErrorIs(t, budgets.SetOrgTimezone(ctx, org, timezone), ErrBudgetInvalid, timezone)
		}
		require.NoError(t, budgets.SetOrgTimezone(ctx, org, "Asia/Tokyo"))
		saved, err := budgets.SetOrgBudget(ctx, org, valid)
		require.NoError(t, err)
		assert.Equal(t, domain.CostBudgetOrganization, saved.Scope)
	})
}

func TestBudgetPerRun(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	scope, err := store.NewProjectScope("proj-1")
	require.NoError(t, err)
	// reportAs sends what the holder of one claim of run-1's first attempt has spent.
	reportAs := func(budgets *Budgets, claim, total int64) (CostReportResult, error) {
		return budgets.ReportRunCost(ctx, scope, CostReport{RunID: "run-1", Attempt: 1, Claim: claim, TotalMicroUSD: total})
	}
	report := func(budgets *Budgets, total int64) (CostReportResult, error) { return reportAs(budgets, 1, total) }
	setup := func(budgetList ...domain.CostBudget) (*fakeBudgetData, *Budgets) {
		data := newFakeBudgetData(budgetList...)
		data.claim("run-1")
		return data, newTestBudgets(data, budgetNow)
	}
	perRun := func(action domain.CostBudgetAction) domain.CostBudget {
		return jobBudget("b1", domain.CostPeriodRun, 100, action)
	}

	t.Run("USE-061 a block budget ends the run when its spend passes the limit and keeps the cost", func(t *testing.T) {
		t.Parallel()
		data, budgets := setup(perRun(domain.CostBudgetBlock))

		atLimit, err := report(budgets, 100)
		require.NoError(t, err, "the limit itself may be spent")
		assert.Equal(t, int64(100), atLimit.RunMicroUSD)
		assert.Equal(t, domain.RunStateRunning, atLimit.State)

		over, err := report(budgets, 101)
		require.ErrorIs(t, err, ErrBudgetExhausted)

		assert.Equal(t, CostReportResult{
			RunMicroUSD: 101, PreviousState: domain.RunStateRunning, State: domain.RunStateDeadLetter,
		}, over)
		assert.Equal(t, domain.RunStateDeadLetter, data.state("run-1"))
		assert.Equal(t, domain.FailureReasonNonRetryable, data.runs["run-1"].failure["failure_reason"])
		assert.Equal(t, budgetNow, data.runs["run-1"].failure["finished_at"])
		assert.Contains(t, data.runs["run-1"].failure["error"], "b1")
		assert.Len(t, data.charges, 2, "what the run did stays recorded")
		assert.Len(t, data.breaches, 1)
	})

	t.Run("RUNS-142 a block applies the dead-letter cap", func(t *testing.T) {
		t.Parallel()
		for policy, want := range map[deadletter.Policy]domain.RunStateName{
			deadletter.Reject:     domain.RunStateFailed,
			deadletter.DropOldest: domain.RunStateDeadLetter,
		} {
			data, budgets := setup(perRun(domain.CostBudgetBlock))
			data.deadLetters = 1
			budgets.WithDeadLetterCap(deadletter.NewCap(nil, deadletter.Limits{MaxPerJob: 1, Policy: policy}, nil))

			result, err := report(budgets, 101)

			require.ErrorIs(t, err, ErrBudgetExhausted, policy)
			assert.Equal(t, want, result.State, policy)
			assert.Equal(t, want, data.state("run-1"), policy)
			assert.Equal(t, domain.FailureReasonNonRetryable, data.runs["run-1"].failure["failure_reason"], policy)
			assert.Contains(t, data.runs["run-1"].failure["error"], "b1", policy)
			assert.Equal(t, policy == deadletter.Reject,
				strings.Contains(data.runs["run-1"].failure["error"].(string), "dlq overflow"), policy)
			assert.Equal(t, policy == deadletter.DropOldest, len(data.trimmed) == 1,
				"under DropOldest the move carries the limits and hides what it overflows in its own transaction: %s", policy)
			assert.Zero(t, data.masked, "the cap does not hide a second time: %s", policy)
		}
	})

	t.Run("USE-061 a warn budget only announces", func(t *testing.T) {
		t.Parallel()
		data, budgets := setup(perRun(domain.CostBudgetWarn))
		_, err := report(budgets, 500)
		require.NoError(t, err)
		assert.Equal(t, domain.RunStateRunning, data.state("run-1"))
		assert.Len(t, data.breaches, 1)
	})

	t.Run("USE-061 a hold budget pauses the run, and an approved run is not held again", func(t *testing.T) {
		t.Parallel()
		data, budgets := setup(perRun(domain.CostBudgetHold))
		_, err := report(budgets, 101)
		require.ErrorIs(t, err, ErrBudgetHeld)
		assert.Equal(t, domain.RunStatePaused, data.state("run-1"))
		require.True(t, data.holds["run-1"].open)

		// The execution that was held may still say what it went on to spend.
		late, err := report(budgets, 150)
		require.ErrorIs(t, err, ErrBudgetHeld)
		assert.Equal(t, int64(150), late.RunMicroUSD)
		assert.Equal(t, domain.RunStatePaused, late.State)

		require.NoError(t, budgets.Approve(ctx, scope, "run-1", projectApprover("person")))
		data.runs["run-1"].state = domain.RunStateRunning
		_, err = reportAs(budgets, data.runs["run-1"].generation, 40)
		require.NoError(t, err)
		assert.Equal(t, domain.RunStateRunning, data.state("run-1"))
	})

	t.Run("USE-061 a report is a total, so sending it again or late records nothing twice", func(t *testing.T) {
		t.Parallel()
		data, budgets := setup(perRun(domain.CostBudgetBlock))
		for _, total := range []int64{30, 80, 80, 50, 0} {
			result, err := report(budgets, total)
			require.NoError(t, err)
			assert.LessOrEqual(t, result.RunMicroUSD, int64(80))
		}
		require.Len(t, data.charges, 2)
		var recorded int64
		for _, charge := range data.charges {
			recorded += charge.AmountMicroUSD
			assert.Equal(t, domain.UsageMeterReportedCost, charge.Meter, "reported cost is never priced")
			assert.Equal(t, domain.CostExecutionModeReported, charge.ExecutionMode)
			assert.True(t, charge.KeepReservation, "the run's own price is still to come")
		}
		assert.Equal(t, int64(80), recorded)
	})

	t.Run("USE-061 a later claim reports from zero and the run's budget counts every claim", func(t *testing.T) {
		t.Parallel()
		data, budgets := setup(perRun(domain.CostBudgetBlock))
		_, err := report(budgets, 60)
		require.NoError(t, err)
		data.runs["run-1"].generation = 2

		result, err := reportAs(budgets, 2, 60)

		require.ErrorIs(t, err, ErrBudgetExhausted)
		assert.Equal(t, int64(120), result.RunMicroUSD)
	})

	t.Run("USE-061 a waiting run records the cost and is stopped at its next claim, not now", func(t *testing.T) {
		t.Parallel()
		data, budgets := setup(perRun(domain.CostBudgetBlock))
		data.runs["run-1"].state, data.runs["run-1"].generation = domain.RunStateWaiting, 2

		result, err := report(budgets, 101)

		require.ErrorIs(t, err, ErrBudgetExhausted)
		assert.Equal(t, domain.RunStateWaiting, result.State)
		assert.Equal(t, int64(101), result.RunMicroUSD)
	})

	t.Run("USE-061 USE-058 a day budget the report uses up is announced and does not stop the run", func(t *testing.T) {
		t.Parallel()
		data, budgets := setup(projectBudget("day", domain.CostPeriodDay, 100, domain.CostBudgetBlock))
		_, err := report(budgets, 500)
		require.NoError(t, err)
		assert.Equal(t, domain.RunStateRunning, data.state("run-1"))
		assert.Len(t, data.breaches, 1)
	})

	t.Run("USE-061 a project that set no cap lets one run report 10,000 US dollars", func(t *testing.T) {
		t.Parallel()
		_, budgets := setup()
		result, err := report(budgets, 10_000_000_000)
		require.NoError(t, err)
		assert.Equal(t, int64(10_000_000_000), result.RunMicroUSD)
	})

	t.Run("USE-061 the project's cap covers what every claim of the run reports", func(t *testing.T) {
		t.Parallel()
		data, budgets := setup(perRun(domain.CostBudgetWarn))
		data.reportCap = 200
		_, err := report(budgets, 150)
		require.NoError(t, err)
		data.runs["run-1"].generation = 2

		_, err = reportAs(budgets, 2, 51)

		var capErr *RunCostCapError
		require.ErrorAs(t, err, &capErr)
		assert.Equal(t, RunCostCapError{CapMicroUSD: 200, EarlierMicroUSD: 150}, *capErr)
		assert.Len(t, data.charges, 1, "a rejected report records nothing")
		assert.Equal(t, domain.RunStateRunning, data.state("run-1"))
		result, err := reportAs(budgets, 2, 50)
		require.NoError(t, err, "the cap itself may be reported")
		assert.Equal(t, int64(200), result.RunMicroUSD)
	})

	t.Run("USE-061 a report with no budget is still recorded", func(t *testing.T) {
		t.Parallel()
		data, budgets := setup()
		result, err := report(budgets, 7)
		require.NoError(t, err)
		assert.Equal(t, int64(7), result.RunMicroUSD)
		assert.Len(t, data.charges, 1)
	})

	for name, tc := range map[string]struct {
		change  func(*fakeBudgetRun)
		report  CostReport
		wantErr error
	}{
		"USE-060 USE-061 a negative cost is rejected": {report: CostReport{RunID: "run-1", Attempt: 1, Claim: 1, TotalMicroUSD: -1}, wantErr: ErrBudgetInvalid},
		"USE-060 USE-061 a mistaken unit is rejected": {
			report:  CostReport{RunID: "run-1", Attempt: 1, Claim: 1, TotalMicroUSD: domain.DefaultMaxReportedCostPerRunMicroUSD + 1},
			wantErr: ErrRunCostCapExceeded,
		},
		"USE-061 a value that would overflow a sum is rejected": {
			report: CostReport{RunID: "run-1", Attempt: 1, Claim: 1, TotalMicroUSD: math.MaxInt64}, wantErr: ErrRunCostCapExceeded,
		},
		"ACC-089 a claim the run has moved past cannot report": {
			report: CostReport{RunID: "run-1", Attempt: 1, Claim: 1, TotalMicroUSD: 1}, wantErr: store.ErrRunConflict,
			change: func(r *fakeBudgetRun) { r.generation = 2 },
		},
		"ACC-089 a report with no claim cannot": {
			report: CostReport{RunID: "run-1", Attempt: 1, TotalMicroUSD: 1}, wantErr: store.ErrRunConflict,
			change: func(r *fakeBudgetRun) { r.state, r.generation = domain.RunStateWaiting, 1 },
		},
		"USE-061 another attempt cannot report":         {report: CostReport{RunID: "run-1", Attempt: 2, Claim: 1, TotalMicroUSD: 1}, wantErr: store.ErrRunConflict},
		"USE-061 a run that is queued again cannot":     {report: CostReport{RunID: "run-1", Attempt: 1, Claim: 1, TotalMicroUSD: 1}, wantErr: store.ErrRunConflict, change: func(r *fakeBudgetRun) { r.state = domain.RunStateQueued }},
		"USE-061 an unknown run is not found":           {report: CostReport{RunID: "run-2", Attempt: 1, Claim: 1, TotalMicroUSD: 1}, wantErr: store.ErrRunNotFound},
		"USE-061 an ended run cannot report more spend": {report: CostReport{RunID: "run-1", Attempt: 1, Claim: 1, TotalMicroUSD: 1}, wantErr: store.ErrRunConflict, change: func(r *fakeBudgetRun) { r.state = domain.RunStateCompleted }},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			data, budgets := setup(perRun(domain.CostBudgetBlock))
			if tc.change != nil {
				tc.change(data.runs["run-1"])
			}
			_, err := budgets.ReportRunCost(ctx, scope, tc.report)
			require.ErrorIs(t, err, tc.wantErr)
			assert.Empty(t, data.charges)
		})
	}
}

func TestBudgetWindows(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	query := func(t *testing.T, budget domain.CostBudget, projectZone, orgZone string, at time.Time) domain.CostUseQuery {
		t.Helper()
		data := newFakeBudgetData(budget)
		data.set.ProjectTimezone, data.set.OrgTimezone = projectZone, orgZone
		require.NoError(t, newTestBudgets(data, at).Admit(ctx, data.claim("run-1")))
		require.Len(t, data.queries, 1)
		return data.queries[0]
	}
	day := projectBudget("b1", domain.CostPeriodDay, 1000, domain.CostBudgetBlock)
	month := projectBudget("b1", domain.CostPeriodMonth, 1000, domain.CostBudgetBlock)

	t.Run("USE-062 a day begins at midnight in the project timezone", func(t *testing.T) {
		t.Parallel()
		// 14:59:59Z and 15:00:00Z are the two sides of midnight in Tokyo.
		before := query(t, day, "Asia/Tokyo", "", time.Date(2026, time.December, 10, 14, 59, 59, 0, time.UTC))
		after := query(t, day, "Asia/Tokyo", "", time.Date(2026, time.December, 10, 15, 0, 0, 0, time.UTC))
		assert.True(t, before.From.Equal(time.Date(2026, time.December, 9, 15, 0, 0, 0, time.UTC)), before.From)
		assert.True(t, before.To.Equal(after.From), "one day ends where the next begins")
		assert.True(t, after.From.Equal(time.Date(2026, time.December, 10, 15, 0, 0, 0, time.UTC)), after.From)
	})

	t.Run("USE-062 a day is 23 hours long when the clocks go forward", func(t *testing.T) {
		t.Parallel()
		q := query(t, day, "Europe/Berlin", "", time.Date(2027, time.March, 28, 12, 0, 0, 0, time.UTC))
		assert.Equal(t, 23*time.Hour, q.To.Sub(q.From))
	})

	t.Run("USE-063 a month begins on its first day in the project timezone", func(t *testing.T) {
		t.Parallel()
		last := query(t, month, "", "", time.Date(2026, time.December, 31, 23, 59, 59, 0, time.UTC))
		first := query(t, month, "", "", time.Date(2027, time.January, 1, 0, 0, 0, 0, time.UTC))
		assert.True(t, last.From.Equal(time.Date(2026, time.December, 1, 0, 0, 0, 0, time.UTC)))
		assert.True(t, last.To.Equal(first.From))
		west := query(t, month, "America/New_York", "", time.Date(2027, time.January, 1, 2, 0, 0, 0, time.UTC))
		assert.True(t, west.From.Equal(time.Date(2026, time.December, 1, 5, 0, 0, 0, time.UTC)), west.From)
	})

	t.Run("USE-063 spend that used up last month does not stop the first run of the new month", func(t *testing.T) {
		t.Parallel()
		data := newFakeBudgetData(month)
		data.charges["k"] = domain.CostCharge{Key: "k", AmountMicroUSD: 1000, At: time.Date(2026, time.December, 31, 23, 0, 0, 0, time.UTC)}
		require.ErrorIs(t, newTestBudgets(data, time.Date(2026, time.December, 31, 23, 59, 0, 0, time.UTC)).Admit(ctx, data.claim("run-1")), ErrBudgetExhausted)
		require.NoError(t, newTestBudgets(data, time.Date(2027, time.January, 1, 0, 0, 0, 0, time.UTC)).Admit(ctx, data.claim("run-2")))
	})

	t.Run("USE-128 an organization day begins at midnight in the organization timezone", func(t *testing.T) {
		t.Parallel()
		q := query(t, orgBudget("o1", domain.CostPeriodDay, 1000, domain.CostBudgetBlock), "America/New_York", "Asia/Tokyo",
			time.Date(2026, time.December, 10, 15, 0, 0, 0, time.UTC))
		assert.True(t, q.Organization)
		assert.True(t, q.From.Equal(time.Date(2026, time.December, 10, 15, 0, 0, 0, time.UTC)), q.From)
	})
}

func TestBudgetsCombined(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	t.Run("USE-064 a project day and a job run budget both breached refuse with the block and list both", func(t *testing.T) {
		t.Parallel()
		data := newFakeBudgetData(
			projectBudget("day", domain.CostPeriodDay, 100, domain.CostBudgetHold),
			jobBudget("run", domain.CostPeriodRun, 0, domain.CostBudgetBlock),
		).spends(100)
		err := newTestBudgets(data, budgetNow).Admit(ctx, data.claim("run-1"))
		require.ErrorIs(t, err, ErrBudgetExhausted)
		assert.ElementsMatch(t, []string{"day", "run"}, budgetError(t, err).BudgetIDs)
		assert.Equal(t, domain.RunStateRunning, data.state("run-1"), "a block wins over the hold")
		assert.Len(t, data.breaches, 2)
	})

	t.Run("USE-064 hold wins over warn", func(t *testing.T) {
		t.Parallel()
		data := newFakeBudgetData(
			projectBudget("w", domain.CostPeriodDay, 100, domain.CostBudgetWarn),
			projectBudget("h", domain.CostPeriodMonth, 100, domain.CostBudgetHold),
		).spends(100)
		err := newTestBudgets(data, budgetNow).Admit(ctx, data.claim("run-1"))
		require.ErrorIs(t, err, ErrBudgetHeld)
		assert.ElementsMatch(t, []string{"w", "h"}, budgetError(t, err).BudgetIDs)
	})

	t.Run("USE-128 an organization budget refuses a run and names itself without its amounts", func(t *testing.T) {
		t.Parallel()
		data := newFakeBudgetData(orgBudget("o1", domain.CostPeriodDay, 100, domain.CostBudgetBlock)).spends(5000)
		err := newTestBudgets(data, budgetNow).Admit(ctx, data.claim("run-1"))
		require.ErrorIs(t, err, ErrBudgetExhausted)
		be := budgetError(t, err)
		assert.Equal(t, []string{"o1"}, be.BudgetIDs)
		assert.Zero(t, be.LimitMicro)
		assert.Zero(t, be.SpendMicro)
		assert.NotContains(t, err.Error(), "5000")
		require.NotEmpty(t, data.queries)
		assert.True(t, data.queries[0].Organization, "spend is counted across the organization")
	})

	t.Run("USE-129 an organization and a project budget both breached list both and the stricter wins", func(t *testing.T) {
		t.Parallel()
		data := newFakeBudgetData(
			orgBudget("o1", domain.CostPeriodDay, 100, domain.CostBudgetBlock),
			projectBudget("p1", domain.CostPeriodDay, 100, domain.CostBudgetWarn),
		).spends(100)
		err := newTestBudgets(data, budgetNow).Admit(ctx, data.claim("run-1"))
		require.ErrorIs(t, err, ErrBudgetExhausted)
		assert.ElementsMatch(t, []string{"o1", "p1"}, budgetError(t, err).BudgetIDs)
	})
}

func projectApprover(id string) BudgetApprover {
	return BudgetApprover{ID: id, Project: true}
}

func TestBudgetsFollowTheDatabaseClock(t *testing.T) {
	t.Parallel()

	t.Run("DUR-091 DUR-103 a process a day ahead still counts the database's day", func(t *testing.T) {
		t.Parallel()
		data := newFakeBudgetData(projectBudget("day", domain.CostPeriodDay, 100, domain.CostBudgetBlock))
		data.set.Now = budgetNow
		data.charges["k"] = domain.CostCharge{Key: "k", AmountMicroUSD: 100, At: budgetNow}
		budgets := newTestBudgets(data, budgetNow.AddDate(0, 0, 1))

		err := budgets.Admit(context.Background(), data.claim("run-1"))

		assert.ErrorIs(t, err, ErrBudgetExhausted)
	})
}
