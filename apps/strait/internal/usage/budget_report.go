package usage

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"time"

	"strait/internal/deadletter"
	"strait/internal/domain"
	"strait/internal/store"
)

// CostReport is what a running run says it has cost.
type CostReport struct {
	RunID string
	// Attempt is the attempt the reporter was started for.
	Attempt int
	// Claim is the claim generation the reporter was handed.
	Claim int64
	// TotalMicroUSD is what this execution has cost so far. It is a total and not an
	// increment, so sending a report again, or late, records nothing twice.
	TotalMicroUSD int64
}

// CostReportResult is what a report left behind.
type CostReportResult struct {
	// RunMicroUSD is everything recorded for the run, over all its executions.
	RunMicroUSD int64
	// PreviousState and State are the run's state before and after the report.
	PreviousState domain.RunStateName
	State         domain.RunStateName
}

// runReportKeyPrefix groups the ledger rows of every report of a run.
func runReportKeyPrefix(runID string) string { return "run_report:" + runID + ":" }

// reportKeyPrefix groups the ledger rows of the reports of one claim of a run. A later
// claim runs the work again and reports from zero.
func reportKeyPrefix(runID string, generation int64) string {
	return runReportKeyPrefix(runID) + strconv.FormatInt(generation, 10) + ":"
}

// ReportRunCost records the cost a run has reached and applies its per-run budgets to
// everything the run has spent. A block budget it has passed ends a running run as
// non-retryable and returns ErrBudgetExhausted; a hold budget pauses it and returns
// ErrBudgetHeld; a warn budget only announces the breach. Day and month budgets are
// announced when the report uses them up and apply from the next claim. What the run
// already did stays recorded.
//
// A run that is not running is not moved: its next claim is decided on what it has spent.
// A report for another attempt, for a claim the run has moved past, or for a run that is
// neither running, waiting, nor paused, returns store.ErrRunConflict and records nothing. A report that would take the run's
// reported cost past the project's max_reported_cost_per_run_microusd returns a
// *RunCostCapError, records nothing, and moves nothing.
//
//nolint:cyclop,gocognit,gocyclo,maintidx // one transaction that records a cost and applies the run budgets
func (b *Budgets) ReportRunCost(ctx context.Context, scope store.ProjectScope, report CostReport) (CostReportResult, error) {
	if report.TotalMicroUSD < 0 {
		return CostReportResult{}, NewBudgetInvalid("a run cost must not be negative")
	}
	var (
		decision budgetDecision
		result   CostReportResult
	)
	err := b.data.InBudgetTx(ctx, func(ctx context.Context, tx BudgetTx) error {
		decision, result = budgetDecision{}, CostReportResult{}
		// The lock makes the reports of one run take turns: each records the difference to
		// what is recorded already.
		run, err := tx.LockRunForCost(ctx, scope, report.RunID)
		if err != nil {
			return err
		}
		if run.Attempt != report.Attempt || !reportsCost(run.State) ||
			!domain.RunClaimHeld(run.State, run.Generation, report.Claim) {
			return fmt.Errorf("%w: run %s is not executing attempt %d under claim %d",
				store.ErrRunConflict, report.RunID, report.Attempt, report.Claim)
		}
		set, err := tx.CostBudgetsForJob(ctx, scope, run.JobID)
		if err != nil {
			return err
		}
		result.PreviousState, result.State = run.State, run.State
		claim := RunClaim{
			ProjectID: scope.ProjectID(), JobID: run.JobID, RunID: report.RunID,
			Generation: report.Claim, State: run.State,
		}
		if err := b.recordReport(ctx, tx, scope, claim, report.TotalMicroUSD, b.instant(set)); err != nil {
			return err
		}
		use, err := tx.SumCostUse(ctx, scope, domain.CostUseQuery{RunID: report.RunID}, BudgetCostGrace)
		if err != nil {
			return err
		}
		result.RunMicroUSD = use.SpentMicroUSD

		used, err := b.usedUp(ctx, tx, scope, set, claim)
		if err != nil {
			return err
		}
		if err := b.announce(ctx, tx, scope, report.RunID, used); err != nil {
			return err
		}
		approved, err := tx.ApprovedCostBudgets(ctx, scope, report.RunID)
		if err != nil {
			return err
		}
		// Only a per-run budget stops a run that is already working.
		decision.breaches = slices.DeleteFunc(used, func(breach budgetBreach) bool {
			return breach.budget.Period != domain.CostPeriodRun ||
				(breach.budget.OnBreach != domain.CostBudgetBlock && slices.Contains(approved, breach.budget.ID))
		})
		result.State, err = b.stopRunning(ctx, tx, scope, claim, decision)
		return err
	})
	if err != nil {
		return CostReportResult{}, fmt.Errorf("report cost of run %s: %w", report.RunID, err)
	}
	if action := decision.action(); action == domain.CostBudgetBlock || action == domain.CostBudgetHold {
		return result, decision.err()
	}
	return result, nil
}

// reportsCost reports whether a run in state may still have an execution that reports: a
// working one, one waiting, or one a hold paused while it worked.
func reportsCost(state domain.RunStateName) bool {
	switch state {
	case domain.RunStateRunning, domain.RunStateWaiting, domain.RunStatePaused:
		return true
	default:
		return false
	}
}

// recordReport records the difference between total and what the claim has reported, once
// the run stays within the project's cap with it.
func (b *Budgets) recordReport(ctx context.Context, tx BudgetTx, scope store.ProjectScope, claim RunClaim, total int64,
	at time.Time,
) error {
	settings, err := tx.GetProjectSettings(ctx, scope)
	if err != nil {
		return err
	}
	prefix := reportKeyPrefix(claim.RunID, claim.Generation)
	recorded, err := tx.SumReportedRunCost(ctx, scope, claim.RunID, prefix)
	if err != nil {
		return err
	}
	ofRun, err := tx.SumReportedRunCost(ctx, scope, claim.RunID, runReportKeyPrefix(claim.RunID))
	if err != nil {
		return err
	}
	limit, earlier := settings.MaxReportedCostPerRunMicroUSD, ofRun-recorded
	// Compared by subtraction: total comes from the caller and could overflow a sum.
	if total > limit-earlier {
		return &RunCostCapError{CapMicroUSD: limit, EarlierMicroUSD: earlier}
	}
	if total <= recorded {
		return nil
	}
	_, err = tx.SettleCost(ctx, scope, domain.CostCharge{
		Key: prefix + strconv.FormatInt(total, 10), RunID: claim.RunID,
		ExecutionMode: domain.CostExecutionModeReported, Meter: domain.UsageMeterReportedCost,
		AmountMicroUSD: total - recorded, At: at, KeepReservation: true,
	})
	return err
}

// stopRunning applies a block or hold decision to a running run and returns the state the
// run is left in.
func (b *Budgets) stopRunning(ctx context.Context, tx BudgetTx, scope store.ProjectScope, claim RunClaim,
	decision budgetDecision,
) (domain.RunStateName, error) {
	if claim.State != domain.RunStateRunning {
		return claim.State, nil
	}
	switch decision.action() {
	case domain.CostBudgetBlock:
		// Under DropOldest the move hides what it overflows in its own transaction, so a stop
		// that is killed before it commits leaves the cap as it was. Under Reject the run may
		// end failed, which the cap decides before the move.
		target, runError, trim := domain.RunStateDeadLetter, decision.err().Error(), b.deadLetter.TrimOnEntry()
		if trim == (domain.DLQLimits{}) {
			target, runError = b.deadLetter.In(tx).Target(ctx,
				deadletter.Run{ProjectID: claim.ProjectID, JobID: claim.JobID, RunID: claim.RunID}, runError)
		}
		return target, tx.UpdateRunStatusTrimmed(store.WithRunClaim(ctx, claim.RunID, claim.Generation),
			claim.RunID, claim.State, target, map[string]any{
				"finished_at":    b.now(),
				"error":          runError,
				"failure_reason": domain.FailureReasonNonRetryable,
			}, trim)
	case domain.CostBudgetHold:
		return domain.RunStatePaused, b.hold(ctx, tx, scope, claim, decision)
	default:
		return claim.State, nil
	}
}
