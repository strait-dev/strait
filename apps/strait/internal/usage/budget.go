package usage

import (
	"context"
	"log/slog"
	"time"

	"strait/internal/domain"
)

// Project budget actions. A budget with action "block" or "reject" refuses new
// runs once the month's spend reaches it. Any other action ("notify" is the
// default) only reports.
const (
	BudgetActionBlock  = "block"
	BudgetActionReject = "reject"
	BudgetActionNotify = "notify"
)

// ReasonProjectBudgetReached is the BudgetError reason when a project's monthly
// budget refused a run.
const ReasonProjectBudgetReached = "project_budget_reached"

// ReasonRunEstimateExceedsBudget is the BudgetError reason when a job's average
// run cost is more than what is left of the project's monthly budget.
const ReasonRunEstimateExceedsBudget = "run_estimate_exceeds_budget"

// JobCostEstimator returns the average cost of a job's recent runs. A estimate
// with a zero sample count is a flat-rate placeholder, not history.
type JobCostEstimator interface {
	GetJobCostEstimate(ctx context.Context, jobID string) (*domain.JobCostEstimate, error)
}

// BudgetChecker decides whether a project may start another run given its
// monthly budget. The budget lives on the project and the spend is the sum of
// the project's run cost records since the first day of the UTC month.
type BudgetChecker struct {
	store      BudgetStore
	logger     *slog.Logger
	thresholds *ThresholdNotifier
	estimator  JobCostEstimator
	now        func() time.Time
}

// NewBudgetChecker returns a checker over store. It returns nil for a nil
// store; a nil checker allows everything.
func NewBudgetChecker(store BudgetStore, logger *slog.Logger) *BudgetChecker {
	if store == nil {
		return nil
	}
	if logger == nil {
		logger = slog.Default()
	}
	return &BudgetChecker{store: store, logger: logger, now: time.Now}
}

// WithThresholds makes the checker report the 80, 90, and 100 percent
// crossings of a project budget through n. Reports are advisory and never
// change the decision.
func (b *BudgetChecker) WithThresholds(n *ThresholdNotifier) *BudgetChecker {
	if b != nil {
		b.thresholds = n
	}
	return b
}

// WithEstimator makes CheckRunBudget refuse a run whose job's average cost is
// more than the budget that is left. Without it only the spend is checked.
func (b *BudgetChecker) WithEstimator(e JobCostEstimator) *BudgetChecker {
	if b != nil {
		b.estimator = e
	}
	return b
}

// CheckRunBudget is CheckProjectBudgetLimit plus the cost estimate gate: when
// the budget blocks, the job has run history, and spend plus the job's average
// run cost would pass the budget, the run is refused with
// ReasonRunEstimateExceedsBudget before it starts. A job with no history is
// allowed, because its estimate is a flat placeholder. An estimate that cannot
// be read is logged and skipped: it is a forecast, and the spend check above it
// still holds. A "notify" budget never blocks on an estimate.
func (b *BudgetChecker) CheckRunBudget(ctx context.Context, projectID, jobID string) error {
	return b.check(ctx, projectID, jobID)
}

// CheckProjectBudgetLimit refuses the run when the project crossed its monthly
// budget and the budget action is "block" or "reject". It returns a
// *BudgetError (ErrBudgetExhausted) with the budget and spend, or a
// *DegradedError when the budget or spend cannot be read: a blocking budget
// fails closed. A project with no budget row, no budget, or a "notify" action
// is allowed. An empty projectID is allowed so callers need no guard.
func (b *BudgetChecker) CheckProjectBudgetLimit(ctx context.Context, projectID string) error {
	return b.check(ctx, projectID, "")
}

func (b *BudgetChecker) check(ctx context.Context, projectID, jobID string) error {
	if b == nil || projectID == "" {
		return nil
	}

	budget, action, err := b.store.GetProjectBudget(ctx, projectID)
	if err != nil {
		b.logger.Warn("failed to read project budget", "project_id", projectID, "error", err)
		return degraded("read project budget", err)
	}
	if budget < 0 {
		return nil
	}

	blocks := projectBudgetActionBlocks(action)
	if !blocks && b.thresholds == nil {
		return nil
	}

	now := b.now().UTC()
	periodStart := budgetPeriodStart(now)
	spend, err := b.store.GetProjectPeriodSpend(ctx, projectID, periodStart)
	if err != nil {
		b.logger.Warn("failed to read project period spend", "project_id", projectID, "error", err)
		if blocks {
			return degraded("read project period spend", err)
		}
		return nil
	}

	if b.thresholds != nil && budget > 0 {
		b.thresholds.Emit(ctx, projectID, "project_budget", periodStart.Format("2006-01"), spend, budget)
	}

	if blocks && budgetReached(budget, spend) {
		return NewBudgetExhausted(ReasonProjectBudgetReached).WithAmounts(budget, spend)
	}
	if blocks && jobID != "" && b.estimator != nil && budget > 0 {
		return b.checkEstimate(ctx, jobID, budget, spend)
	}
	return nil
}

func (b *BudgetChecker) checkEstimate(ctx context.Context, jobID string, budget, spend int64) error {
	est, err := b.estimator.GetJobCostEstimate(ctx, jobID)
	if err != nil {
		b.logger.Warn("failed to read job cost estimate; skipping the estimate gate", "job_id", jobID, "error", err)
		return nil
	}
	if est == nil || est.SampleCount <= 0 || est.AvgCostMicrousd <= 0 {
		return nil
	}
	if saturatingAdd(spend, est.AvgCostMicrousd) > budget {
		return NewBudgetExhausted(ReasonRunEstimateExceedsBudget).WithAmounts(budget, spend)
	}
	return nil
}

// budgetPeriodStart is the first instant of the UTC month that contains now.
func budgetPeriodStart(now time.Time) time.Time {
	return time.Date(now.Year(), now.Month(), 1, 0, 0, 0, 0, time.UTC)
}

// budgetReached reports whether spend has reached the budget. A budget of zero
// is reached by any spend.
func budgetReached(budgetMicro, spendMicro int64) bool {
	switch {
	case budgetMicro < 0:
		return false
	case budgetMicro == 0:
		return spendMicro > 0
	default:
		return spendMicro >= budgetMicro
	}
}

func projectBudgetActionBlocks(action string) bool {
	switch action {
	case BudgetActionBlock, BudgetActionReject:
		return true
	default:
		return false
	}
}

// ValidBudgetAction reports whether action is a project budget action.
func ValidBudgetAction(action string) bool {
	switch action {
	case BudgetActionBlock, BudgetActionReject, BudgetActionNotify:
		return true
	default:
		return false
	}
}
