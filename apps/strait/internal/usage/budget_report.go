package usage

import (
	"context"
	"fmt"
	"slices"
	"strconv"

	"strait/internal/domain"
	"strait/internal/store"
)

// MaxReportedRunCostMicroUSD is the largest cost one execution of a run may report, one
// million US dollars. A larger value is a mistake of unit, and enough of them would
// overflow the sums over many runs.
const MaxReportedRunCostMicroUSD int64 = 1_000_000_000_000

// CostReport is what a running run says it has cost.
type CostReport struct {
	RunID string
	// Attempt is the attempt the reporter was started for.
	Attempt int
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

// reportKeyPrefix groups the ledger rows of the reports of one claim of a run. A later
// claim runs the work again and reports from zero.
func reportKeyPrefix(runID string, generation int64) string {
	return "run_report:" + runID + ":" + strconv.FormatInt(generation, 10) + ":"
}

// ReportRunCost records the cost a run has reached and applies its per-run budgets to
// everything the run has spent. A block budget it has passed ends a running run as
// non-retryable and returns ErrBudgetExhausted; a hold budget pauses it and returns
// ErrBudgetHeld; a warn budget only announces the breach. Day and month budgets are
// announced when the report uses them up and apply from the next claim. What the run
// already did stays recorded.
//
// A run that is not running is not moved: its next claim is decided on what it has spent.
// A report for another attempt, or for a run that is neither running, waiting, nor paused,
// returns store.ErrRunConflict and records nothing.
func (b *Budgets) ReportRunCost(ctx context.Context, scope store.ProjectScope, report CostReport) (CostReportResult, error) {
	if report.TotalMicroUSD < 0 || report.TotalMicroUSD > MaxReportedRunCostMicroUSD {
		return CostReportResult{}, NewBudgetInvalid("a run cost must be between 0 and " +
			strconv.FormatInt(MaxReportedRunCostMicroUSD, 10) + " microusd")
	}
	var (
		decision budgetDecision
		result   CostReportResult
	)
	err := b.data.InBudgetTx(ctx, func(ctx context.Context, tx BudgetTx) error {
		decision, result = budgetDecision{}, CostReportResult{}
		jobID, err := tx.RunJobID(ctx, scope, report.RunID)
		if err != nil {
			return err
		}
		set, err := tx.CostBudgetsForJob(ctx, scope, jobID)
		if err != nil {
			return err
		}
		// The lock also makes the reports of one run take turns: each records the
		// difference to what is recorded already.
		if err := tx.LockCostBudgets(ctx, scope, orgLockKey(set)); err != nil {
			return err
		}
		run, err := tx.LockRunForCost(ctx, scope, report.RunID)
		if err != nil {
			return err
		}
		if run.Attempt != report.Attempt || !reportsCost(run.State) {
			return fmt.Errorf("%w: run %s is not executing attempt %d", store.ErrRunConflict, report.RunID, report.Attempt)
		}
		result.PreviousState, result.State = run.State, run.State
		claim := RunClaim{
			ProjectID: scope.ProjectID(), JobID: run.JobID, RunID: report.RunID,
			Generation: run.Generation, State: run.State,
		}
		if err := b.recordReport(ctx, tx, scope, claim, report.TotalMicroUSD); err != nil {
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

func (b *Budgets) recordReport(ctx context.Context, tx BudgetTx, scope store.ProjectScope, claim RunClaim, total int64) error {
	prefix := reportKeyPrefix(claim.RunID, claim.Generation)
	recorded, err := tx.SumReportedRunCost(ctx, scope, claim.RunID, prefix)
	if err != nil || total <= recorded {
		return err
	}
	_, err = tx.SettleCost(ctx, scope, domain.CostCharge{
		Key: prefix + strconv.FormatInt(total, 10), RunID: claim.RunID,
		ExecutionMode: domain.CostExecutionModeReported, Meter: domain.UsageMeterReportedCost,
		AmountMicroUSD: total - recorded, At: b.now(), KeepReservation: true,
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
		return domain.RunStateDeadLetter, tx.UpdateRunStatus(store.WithRunClaim(ctx, claim.RunID, claim.Generation),
			claim.RunID, claim.State, domain.RunStateDeadLetter, map[string]any{
				"finished_at":    b.now(),
				"error":          decision.err().Error(),
				"failure_reason": domain.FailureReasonNonRetryable,
			})
	case domain.CostBudgetHold:
		return domain.RunStatePaused, b.hold(ctx, tx, scope, claim, decision)
	default:
		return claim.State, nil
	}
}
