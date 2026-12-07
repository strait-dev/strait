package usage

import (
	"context"
	"errors"
	"slices"
	"strconv"

	"strait/internal/domain"
	"strait/internal/store"
)

// RunClaim is a claimed run that is about to be called.
type RunClaim struct {
	ProjectID string
	JobID     string
	RunID     string
	// Generation is the claim's generation: a later claim of the run has another.
	Generation int64
	// State is the state the claim left the run in.
	State domain.RunStateName
}

// runChargeKey is the cost ledger key of a run's own price.
func runChargeKey(runID string) string { return "strait:cost_recorded:" + runID }

type runEstimate struct {
	// average is the job's average run cost, or 0 when it has no history.
	average int64
}

// reservation is what a claim holds against the budgets until its cost is recorded.
func (e runEstimate) reservation() int64 { return max(e.average, HTTPCostPerRunMicrousd) }

type budgetBreach struct {
	budget domain.CostBudget
	use    domain.CostUse
	// periodKey names the period and limit the breach is announced once for.
	periodKey string
	// estimated is set when only the job's average cost passes the limit.
	estimated bool
}

type budgetDecision struct {
	breaches []budgetBreach
	// spend is what each day or month budget has recorded, for the threshold reports.
	spend []budgetSpend
}

type budgetSpend struct {
	budget domain.CostBudget
	window costWindow
	spent  int64
}

// action is the most restrictive action among the breached budgets, or "" for none.
func (d budgetDecision) action() domain.CostBudgetAction {
	var action domain.CostBudgetAction
	for _, breach := range d.breaches {
		if breach.budget.OnBreach.Rank() > action.Rank() {
			action = breach.budget.OnBreach
		}
	}
	return action
}

func (d budgetDecision) budgetIDs() []string {
	ids := make([]string, len(d.breaches))
	for i, breach := range d.breaches {
		ids[i] = breach.budget.ID
	}
	return ids
}

func (d budgetDecision) reason() string {
	if slices.ContainsFunc(d.breaches, func(b budgetBreach) bool { return !b.estimated }) {
		return ReasonBudgetReached
	}
	return ReasonRunEstimateExceedsBudget
}

// err is the typed error of a block or hold decision. It lists every breached budget, and
// carries the amounts of a project or job budget that decided it.
func (d budgetDecision) err() *BudgetError {
	action := d.action()
	var result *BudgetError
	if action == domain.CostBudgetBlock {
		result = NewBudgetExhausted(d.reason(), d.budgetIDs()...)
	} else {
		result = NewBudgetHeld(d.reason(), d.budgetIDs()...)
	}
	for _, breach := range d.breaches {
		if breach.budget.OnBreach == action && breach.budget.Scope != domain.CostBudgetOrganization {
			return result.WithAmounts(breach.budget.LimitMicroUSD,
				saturatingAdd(breach.use.SpentMicroUSD, breach.use.ReservedMicroUSD))
		}
	}
	return result
}

// orgLockKey is the organization to lock, when one of the budgets spans it.
func orgLockKey(set domain.CostBudgetSet) string {
	if slices.ContainsFunc(set.Budgets, func(b domain.CostBudget) bool { return b.Scope == domain.CostBudgetOrganization }) {
		return set.OrgKey
	}
	return ""
}

// onlyWarns reports that no budget of the set can stop a run.
func onlyWarns(set domain.CostBudgetSet) bool {
	return !slices.ContainsFunc(set.Budgets, func(b domain.CostBudget) bool { return b.OnBreach != domain.CostBudgetWarn })
}

// useQuery selects what budget counts for the run.
func (b *Budgets) useQuery(budget domain.CostBudget, set domain.CostBudgetSet, claim RunClaim) (domain.CostUseQuery, costWindow, error) {
	query := domain.CostUseQuery{
		Organization: budget.Scope == domain.CostBudgetOrganization,
		ExcludeRunID: claim.RunID,
	}
	if budget.Period == domain.CostPeriodRun {
		query.RunID = claim.RunID
		return query, costWindow{Key: claim.RunID}, nil
	}
	if budget.Scope == domain.CostBudgetJob {
		query.JobID = claim.JobID
	}
	timezone := set.ProjectTimezone
	if budget.Scope == domain.CostBudgetOrganization {
		timezone = set.OrgTimezone
	}
	window, err := budgetWindow(budget.Period, timezone, b.now())
	if err != nil {
		return domain.CostUseQuery{}, costWindow{}, err
	}
	query.From, query.To = window.From, window.To
	return query, window, nil
}

// decide compares every budget of the set that the run was not approved to pass with what
// it has used. A budget is breached once it has used its limit, or when the job's average
// run cost no longer fits in what is left.
func (b *Budgets) decide(ctx context.Context, tx BudgetTx, scope store.ProjectScope, set domain.CostBudgetSet,
	claim RunClaim, estimate runEstimate, approved []string,
) (budgetDecision, error) {
	var decision budgetDecision
	for _, budget := range set.Budgets {
		// An approval never passes a budget that blocks.
		if budget.OnBreach != domain.CostBudgetBlock && slices.Contains(approved, budget.ID) {
			continue
		}
		query, window, err := b.useQuery(budget, set, claim)
		if err != nil {
			return budgetDecision{}, err
		}
		use, err := tx.SumCostUse(ctx, scope, query, BudgetCostGrace)
		if err != nil {
			return budgetDecision{}, err
		}
		if budget.Period != domain.CostPeriodRun {
			decision.spend = append(decision.spend, budgetSpend{budget: budget, window: window, spent: use.SpentMicroUSD})
		}
		used := saturatingAdd(use.SpentMicroUSD, use.ReservedMicroUSD)
		reached := used >= budget.LimitMicroUSD
		estimated := !reached && estimate.average > 0 && saturatingAdd(used, estimate.average) > budget.LimitMicroUSD
		if !reached && !estimated {
			continue
		}
		decision.breaches = append(decision.breaches, budgetBreach{
			budget: budget, use: use, estimated: estimated,
			periodKey: breachPeriodKey(window, budget),
		})
	}
	return decision, nil
}

func breachPeriodKey(window costWindow, budget domain.CostBudget) string {
	return window.Key + ":" + strconv.FormatInt(budget.LimitMicroUSD, 10)
}

// announce publishes each breach of a used-up budget once for its period. A budget that
// only the estimate passes is announced only when it stops the run.
func (b *Budgets) announce(ctx context.Context, tx BudgetTx, scope store.ProjectScope, runID string, breaches []budgetBreach) error {
	for _, breach := range breaches {
		if breach.estimated && breach.budget.OnBreach == domain.CostBudgetWarn {
			continue
		}
		if _, err := tx.AnnounceCostBreach(ctx, scope, domain.CostBreach{
			Budget: breach.budget, PeriodKey: breach.periodKey, ProjectID: scope.ProjectID(),
			RunID: runID, SpentMicroUSD: breach.use.SpentMicroUSD,
		}); err != nil {
			return err
		}
	}
	return nil
}

// estimate reads the job's average run cost. It is a forecast: when it cannot be read it
// is logged and the run is judged on what was used.
func (b *Budgets) estimate(ctx context.Context, jobID string) runEstimate {
	if b.estimator == nil || jobID == "" {
		return runEstimate{}
	}
	est, err := b.estimator.GetJobCostEstimate(ctx, jobID)
	if err != nil {
		b.logger.Warn("failed to read job cost estimate; skipping the estimate gate", "job_id", jobID, "error", err)
		return runEstimate{}
	}
	if est == nil || est.SampleCount <= 0 || est.AvgCostMicrousd <= 0 {
		return runEstimate{}
	}
	return runEstimate{average: est.AvgCostMicrousd}
}

func (b *Budgets) reportThresholds(ctx context.Context, projectID string, spend []budgetSpend) {
	if b.thresholds == nil {
		return
	}
	for _, s := range spend {
		// An organization's amounts are not sent to one project's channels.
		if s.budget.Scope == domain.CostBudgetOrganization || s.budget.LimitMicroUSD <= 0 {
			continue
		}
		metric := "project_budget"
		if s.budget.Scope == domain.CostBudgetJob {
			metric = "job_budget:" + s.budget.ScopeID
		}
		b.thresholds.Emit(ctx, projectID, metric, s.window.Key, s.spent, s.budget.LimitMicroUSD)
	}
}

// Admit decides whether a claimed run may be called. It returns nil and reserves the run's
// expected cost; a *BudgetError matching ErrBudgetExhausted when a block budget is
// breached, which ends the run; or one matching ErrBudgetHeld after it paused the run for
// a person. Concurrent admissions against one budget take turns, so they pass a limit by
// less than one run's cost.
//
// When budgets cannot be read or written it returns a *DegradedError, unless every budget
// only warns. A run with no budget is admitted without a transaction.
func (b *Budgets) Admit(ctx context.Context, claim RunClaim) error {
	if b == nil || claim.ProjectID == "" {
		return nil
	}
	scope, err := store.NewProjectScope(claim.ProjectID)
	if err != nil {
		return degraded("scope budgets", err)
	}
	set, err := b.data.CostBudgetsForJob(ctx, scope, claim.JobID)
	if err != nil {
		return degraded("read budgets", err)
	}
	if len(set.Budgets) == 0 {
		return nil
	}
	estimate := b.estimate(ctx, claim.JobID)

	var decision budgetDecision
	err = b.data.InBudgetTx(ctx, func(ctx context.Context, tx BudgetTx) error {
		if err := tx.LockCostBudgets(ctx, scope, orgLockKey(set)); err != nil {
			return err
		}
		approved, err := tx.ApprovedCostBudgets(ctx, scope, claim.RunID)
		if err != nil {
			return err
		}
		if decision, err = b.decide(ctx, tx, scope, set, claim, estimate, approved); err != nil {
			return err
		}
		if err := b.announce(ctx, tx, scope, claim.RunID, decision.breaches); err != nil {
			return err
		}
		switch decision.action() {
		case domain.CostBudgetBlock:
			return nil
		case domain.CostBudgetHold:
			return b.hold(ctx, tx, scope, claim, decision)
		default:
			return tx.ReserveRunCost(ctx, scope, domain.CostReservation{
				RunID: claim.RunID, JobID: claim.JobID,
				ClaimGeneration: claim.Generation, AmountMicroUSD: estimate.reservation(),
			}, runChargeKey(claim.RunID))
		}
	})
	if errors.Is(err, store.ErrRunConflict) {
		// The run changed while the hold was written: the claim is gone and so is the call.
		return NewBudgetHeld(decision.reason(), decision.budgetIDs()...)
	}
	if err != nil {
		if onlyWarns(set) {
			b.logger.Warn("budget check failed; every budget only warns, so the run goes on",
				"project_id", claim.ProjectID, "run_id", claim.RunID, "error", err)
			return nil
		}
		return degraded("check budgets", err)
	}
	b.reportThresholds(ctx, claim.ProjectID, decision.spend)

	if action := decision.action(); action == domain.CostBudgetBlock || action == domain.CostBudgetHold {
		return decision.err()
	}
	return nil
}

// hold pauses the claimed run and records why, in the transaction that decided it.
func (b *Budgets) hold(ctx context.Context, tx BudgetTx, scope store.ProjectScope, claim RunClaim, decision budgetDecision) error {
	from := claim.State
	if from == "" {
		from = domain.RunStateRunning
	}
	if err := tx.UpdateRunStatus(store.WithRunClaim(ctx, claim.RunID, claim.Generation),
		claim.RunID, from, domain.RunStatePaused, nil); err != nil {
		return err
	}
	return tx.OpenCostHold(ctx, scope, domain.CostHold{
		RunID: claim.RunID, JobID: claim.JobID, BudgetIDs: decision.budgetIDs(), Reason: decision.reason(),
	})
}
