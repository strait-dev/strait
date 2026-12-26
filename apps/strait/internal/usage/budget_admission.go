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
	// WorkflowID is set, in place of JobID, for the claim of a workflow run: one call, which reserves, settles
	// at its end with a ledger row of its own (WorkflowCallChargeKey), and is held or refused as a job run is.
	WorkflowID string
	RunID      string
	// Generation is the claim's generation: a later claim of the run has another.
	Generation int64
	// State is the state the claim left the run in.
	State domain.RunStateName
}

// runChargeKey is the cost ledger key of a run's own price.
func runChargeKey(runID string) string { return "strait:cost_recorded:" + runID }

// WorkflowCallChargeKey is the cost ledger key of one call of a workflow run, the call of claim generation.
func WorkflowCallChargeKey(runID string, generation int64) string {
	return runChargeKey(runID) + ":" + strconv.FormatInt(generation, 10)
}

// chargeKey is the ledger key the claim's cost is recorded under.
func (c RunClaim) chargeKey() string {
	if c.WorkflowID != "" {
		return WorkflowCallChargeKey(c.RunID, c.Generation)
	}
	return runChargeKey(c.RunID)
}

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
	for i := range d.breaches {
		breach := &d.breaches[i]
		if breach.budget.OnBreach.Rank() > action.Rank() {
			action = breach.budget.OnBreach
		}
	}
	return action
}

func (d budgetDecision) budgetIDs() []string {
	ids := make([]string, len(d.breaches))
	for i := range d.breaches {
		breach := &d.breaches[i]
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
	for i := range d.breaches {
		breach := &d.breaches[i]
		if breach.budget.OnBreach == action && breach.budget.Scope != domain.CostBudgetOrganization {
			return result.WithAmounts(breach.budget.LimitMicroUSD,
				saturatingAdd(breach.use.SpentMicroUSD, breach.use.ReservedMicroUSD))
		}
	}
	return result
}

// spansOrganization reports that one of the budgets counts every project of the organization.
func spansOrganization(set domain.CostBudgetSet) bool {
	return slices.ContainsFunc(set.Budgets, func(b domain.CostBudget) bool { return b.Scope == domain.CostBudgetOrganization })
}

// onlyWarns reports that no budget of the set can stop a run.
func onlyWarns(set domain.CostBudgetSet) bool {
	return !slices.ContainsFunc(set.Budgets, func(b domain.CostBudget) bool { return b.OnBreach != domain.CostBudgetWarn })
}

// appliedBudget is a budget of a run's set with the window it counts now.
type appliedBudget struct {
	domain.CostBudgetWindow

	// key names the window, or the run for a run budget.
	key string
}

// apply returns each budget of the set with the window it counts now for a run.
func (b *Budgets) apply(set domain.CostBudgetSet, runID string) ([]appliedBudget, error) {
	now := b.instant(set)
	applied := make([]appliedBudget, 0, len(set.Budgets))
	for i := range set.Budgets {
		budget := &set.Budgets[i]
		a := appliedBudget{Budget: *budget, key: runID}
		if budget.Period != domain.CostPeriodRun {
			a.Timezone = set.ProjectTimezone
			if budget.Scope == domain.CostBudgetOrganization {
				a.Timezone = set.OrgTimezone
			}
			window, err := budgetWindow(budget.Period, a.Timezone, now)
			if err != nil {
				return nil, err
			}
			a.From, a.To, a.key = window.From, window.To, window.Key
		}
		applied = append(applied, a)
	}
	return applied, nil
}

func windowsOf(applied []appliedBudget) []domain.CostBudgetWindow {
	windows := make([]domain.CostBudgetWindow, len(applied))
	for i := range applied {
		a := &applied[i]
		windows[i] = a.CostBudgetWindow
	}
	return windows
}

// judge compares what each checked budget has used with its limit. A budget is breached once
// it has used its limit, or when the job's average run cost no longer fits in what is left.
func judge(applied []appliedBudget, uses []domain.CostBudgetUse, estimate runEstimate) budgetDecision {
	var decision budgetDecision
	for _, checked := range uses {
		i := slices.IndexFunc(applied, func(a appliedBudget) bool { return a.Budget.ID == checked.BudgetID })
		if i < 0 {
			continue
		}
		budget, use := applied[i].Budget, checked.Use
		if budget.Period != domain.CostPeriodRun {
			decision.spend = append(decision.spend, budgetSpend{
				budget: budget, window: costWindow{Key: applied[i].key}, spent: use.SpentMicroUSD,
			})
		}
		used := saturatingAdd(use.SpentMicroUSD, use.ReservedMicroUSD)
		reached := used >= budget.LimitMicroUSD
		estimated := !reached && estimate.average > 0 && saturatingAdd(used, estimate.average) > budget.LimitMicroUSD
		if !reached && !estimated {
			continue
		}
		decision.breaches = append(decision.breaches, budgetBreach{
			budget: budget, use: use, estimated: estimated,
			periodKey: breachPeriodKey(applied[i].key, budget),
		})
	}
	return decision
}

// restedOnReservations reports that a budget would not be breached without what runs have
// reserved, so expiring the reservations that no longer count can change the answer.
func restedOnReservations(decision budgetDecision, estimate runEstimate) bool {
	return slices.ContainsFunc(decision.breaches, func(b budgetBreach) bool {
		return b.use.ReservedMicroUSD > 0 &&
			saturatingAdd(b.use.SpentMicroUSD, max(estimate.average, 1)) <= b.budget.LimitMicroUSD
	})
}

func breachPeriodKey(window string, budget domain.CostBudget) string {
	return window + ":" + strconv.FormatInt(budget.LimitMicroUSD, 10)
}

// announce publishes each breach of a used-up budget once for its period. A budget that
// only the estimate passes is announced only when it stops the run.
func (b *Budgets) announce(ctx context.Context, tx BudgetTx, scope store.ProjectScope, runID string, breaches []budgetBreach) error {
	for i := range breaches {
		breach := &breaches[i]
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
	for i := range spend {
		s := &spend[i]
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
// a person. Admissions against one budget take turns on its counter row, so they pass a
// limit by less than one run's cost.
//
// A claim that no budget stops costs two round trips: the budgets, then one conditional
// write on their counters.
//
// When budgets cannot be read or written it returns a *DegradedError, unless every budget
// only warns. A run with no budget is admitted without a write.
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
	applied, err := b.apply(set, claim.RunID)
	if err == nil {
		err = b.seeded(ctx, scope, applied, func() error {
			decision, err = b.admit(ctx, scope, set, claim, applied, estimate)
			return err
		})
	}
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

// errCounterUnseeded rolls back a decision that met a counter of another window.
var errCounterUnseeded = errors.New("budget counter does not cover the current window")

// maxCounterSeeds is how often one decision seeds before it fails. A seeded counter goes
// only when it is dropped or reseeded for another timezone under the decision.
const maxCounterSeeds = 3

// seeded runs decide, and while it reports a counter that does not cover its window, seeds
// the counters and runs it again.
func (b *Budgets) seeded(ctx context.Context, scope store.ProjectScope, applied []appliedBudget, decide func() error) error {
	err := decide()
	for seeds := 0; seeds < maxCounterSeeds && errors.Is(err, errCounterUnseeded); seeds++ {
		if err := b.data.SeedCostBudgetCounters(ctx, scope, windowsOf(applied)); err != nil {
			return err
		}
		err = decide()
	}
	return err
}

// admit reserves with one conditional write. Only when a budget stands in the way does it
// open a transaction, to expire reservations that no longer count and then hold, block, or
// reserve past a warning.
//
//nolint:cyclop,gocognit,gocyclo,maintidx // admission steps run in order and restructuring them is a rate limit review
func (b *Budgets) admit(ctx context.Context, scope store.ProjectScope, set domain.CostBudgetSet, claim RunClaim,
	applied []appliedBudget, estimate runEstimate,
) (budgetDecision, error) {
	admission := domain.CostAdmission{
		Reservation: domain.CostReservation{
			RunID: claim.RunID, JobID: claim.JobID, WorkflowID: claim.WorkflowID,
			ClaimGeneration: claim.Generation, AmountMicroUSD: estimate.reservation(),
		},
		ChargeKey:        claim.chargeKey(),
		EstimateMicroUSD: estimate.average,
		Budgets:          windowsOf(applied),
	}
	check, err := b.data.ReserveCostBudgets(ctx, scope, admission)
	if err != nil {
		return budgetDecision{}, err
	}
	if check.Unseeded {
		return budgetDecision{}, errCounterUnseeded
	}
	decision := judge(applied, check.Budgets, estimate)
	if check.Reserved {
		return decision, nil
	}

	err = b.data.InBudgetTx(ctx, func(ctx context.Context, tx BudgetTx) error {
		if restedOnReservations(decision, estimate) {
			if _, err := tx.ExpireCostReservations(ctx, scope, spansOrganization(set), claim.RunID, BudgetCostGrace); err != nil {
				return err
			}
		}
		check, err := tx.ReserveCostBudgets(ctx, scope, admission)
		if err != nil {
			return err
		}
		if check.Unseeded {
			return errCounterUnseeded
		}
		decision = judge(applied, check.Budgets, estimate)
		if check.Reserved {
			return nil
		}
		if err := b.announce(ctx, tx, scope, claim.RunID, decision.breaches); err != nil {
			return err
		}
		switch decision.action() {
		case domain.CostBudgetBlock:
			return tx.DeleteCostReservation(ctx, scope, claim.RunID)
		case domain.CostBudgetHold:
			if err := b.hold(ctx, tx, scope, claim, decision); err != nil {
				return err
			}
			return tx.RecordUncalledClaim(ctx, scope, claim.RunID)
		default:
			return tx.ReserveRunCost(ctx, scope, admission.Reservation, admission.ChargeKey)
		}
	})
	return decision, err
}

// hold pauses the claimed run, drops what it reserved, and records why, in the transaction
// that decided it.
func (b *Budgets) hold(ctx context.Context, tx BudgetTx, scope store.ProjectScope, claim RunClaim, decision budgetDecision) error {
	from := claim.State
	if from == "" {
		from = domain.RunStateRunning
	}
	if err := tx.DeleteCostReservation(ctx, scope, claim.RunID); err != nil {
		return err
	}
	if err := tx.UpdateRunStatus(store.WithRunClaim(ctx, claim.RunID, claim.Generation),
		claim.RunID, from, domain.RunStatePaused, nil); err != nil {
		return err
	}
	return tx.OpenCostHold(ctx, scope, domain.CostHold{
		RunID: claim.RunID, JobID: claim.JobID, WorkflowID: claim.WorkflowID, BudgetIDs: decision.budgetIDs(),
		Reason: decision.reason(),
	})
}
