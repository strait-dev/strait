package scheduler

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"time"

	"strait/internal/domain"
	"strait/internal/store"
)

// SLOEvaluator periodically evaluates all job SLOs and records results.
type SLOEvaluator struct {
	store          sloEvaluationStore
	logger         *slog.Logger
	advisoryLocker AdvisoryLocker
	wake           sloWake
}

type sloEvaluationStore interface {
	ListAllJobSLOs(ctx context.Context) ([]domain.JobSLO, error)
	// ListJobSLOs reads the objectives of one woken job.
	ListJobSLOs(ctx context.Context, jobID string) ([]domain.JobSLOStatus, error)
	GetJobHealthStatsForWindows(ctx context.Context, windows []store.JobStatsWindow) ([]*store.JobHealthStats, error)
	RecordSLOEvaluation(ctx context.Context, scope store.ProjectScope, eval *domain.JobSLOEvaluation, warning *store.SLOBudgetWarning) error
	PruneSLOEvaluationsBefore(ctx context.Context, cutoff time.Time) (int64, error)
}

// sloEvaluationRetention is how long an evaluation row is kept. Rows older than
// this are deleted at the end of each evaluation cycle.
const sloEvaluationRetention = 90 * 24 * time.Hour

const (
	// sloBudgetWarningThreshold is the remaining error budget under which an
	// evaluation raises slo.budget_warning. A budget at the threshold does not.
	sloBudgetWarningThreshold = 0.2

	// sloBudgetEpsilon absorbs float rounding in the budget formulas, so a
	// budget that is exactly 0.2 by the arithmetic (1 - 8/10 is
	// 0.19999999999999996 in float64) is not read as under it.
	sloBudgetEpsilon = 1e-9
)

func budgetBelowWarning(budget float64) bool {
	return budget < sloBudgetWarningThreshold-sloBudgetEpsilon
}

// NewSLOEvaluator creates a new SLO evaluator.
func NewSLOEvaluator(st sloEvaluationStore, logger *slog.Logger, opts ...SLOEvaluatorOption) *SLOEvaluator {
	if logger == nil {
		logger = slog.Default()
	}
	e := &SLOEvaluator{store: st, logger: logger, wake: newSLOWake()}
	for _, opt := range opts {
		opt(e)
	}
	return e
}

// SLOEvaluatorOption configures the SLO evaluator.
type SLOEvaluatorOption func(*SLOEvaluator)

// WithSLOEvaluatorAdvisoryLocker enables single-leader SLO evaluation across replicas.
func WithSLOEvaluatorAdvisoryLocker(locker AdvisoryLocker) SLOEvaluatorOption {
	return func(e *SLOEvaluator) {
		e.advisoryLocker = locker
	}
}

// WithAdvisoryLocker enables single-leader SLO evaluation across replicas.
func (e *SLOEvaluator) WithAdvisoryLocker(locker AdvisoryLocker) *SLOEvaluator {
	e.advisoryLocker = locker
	return e
}

// Evaluate runs a single evaluation cycle for all SLOs.
func (e *SLOEvaluator) Evaluate(ctx context.Context) error {
	slos, err := e.store.ListAllJobSLOs(ctx)
	if err != nil {
		return fmt.Errorf("list slos: %w", err)
	}

	if len(slos) == 0 {
		return nil
	}

	if err := ctx.Err(); err != nil {
		return err
	}
	now := time.Now()
	// A failed read still lets the old evaluations be pruned.
	stats, statsErr := e.readStats(ctx, slos, now)
	// stats is empty when the read failed, and in the order of slos otherwise.
	for i := range stats {
		slo := slos[i]
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := e.evaluateSLO(ctx, slo, stats[i], now, true); err != nil {
			e.logger.Warn("slo evaluation failed",
				"slo_id", slo.ID,
				"job_id", slo.JobID,
				"metric", slo.Metric,
				"error", err,
			)
		}
	}

	pruned, err := e.store.PruneSLOEvaluationsBefore(ctx, now.Add(-sloEvaluationRetention))
	if err != nil {
		e.logger.Warn("failed to prune slo evaluations", "error", err)
	} else if pruned > 0 {
		e.logger.Debug("pruned slo evaluations", "count", pruned)
	}

	return statsErr
}

// Run starts periodic SLO evaluation until ctx is canceled.
//
//nolint:gocognit // the periodic and coalesced wake arms stay in one select
func (e *SLOEvaluator) Run(ctx context.Context, interval time.Duration) {
	if interval <= 0 {
		interval = defaultSLOEvaluatorInterval
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	// early fires once the wake delay has passed since the first wake, so the
	// runs that finish meanwhile share one evaluation.
	var earlyTimer *time.Timer
	var early <-chan time.Time
	defer func() {
		if earlyTimer != nil {
			earlyTimer.Stop()
		}
	}()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			runSchedulerCycleCheckIn(ctx, interval, func() {
				if _, err := e.evaluateWithOptionalLeader(ctx); err != nil {
					e.logger.Warn("slo evaluation cycle failed", "error", err)
				}
			})
		case <-e.wake.signal:
			if early == nil {
				if earlyTimer == nil {
					earlyTimer = time.NewTimer(e.wake.delay)
				} else {
					earlyTimer.Reset(e.wake.delay)
				}
				early = earlyTimer.C
			}
		case <-early:
			early = nil
			if _, err := runWithOptionalAdvisoryLock(ctx, e.advisoryLocker, sloEvaluatorLockID, e.evaluateWoken); err != nil {
				e.logger.Warn("early slo evaluation failed", "error", err)
			}
		}
	}
}

// readStats reads the runs each objective looks back over, in one query. The
// result is in the order of the objectives.
func (e *SLOEvaluator) readStats(ctx context.Context, slos []domain.JobSLO, now time.Time) ([]*store.JobHealthStats, error) {
	windows := make([]store.JobStatsWindow, len(slos))
	for i, slo := range slos {
		windows[i] = store.JobStatsWindow{JobID: slo.JobID, Since: now.Add(-slo.Window())}
	}
	stats, err := e.store.GetJobHealthStatsForWindows(ctx, windows)
	if err != nil {
		return nil, fmt.Errorf("get health stats: %w", err)
	}
	return stats, nil
}

func (e *SLOEvaluator) evaluateWithOptionalLeader(ctx context.Context) (bool, error) {
	return runWithOptionalAdvisoryLock(ctx, e.advisoryLocker, sloEvaluatorLockID, e.Evaluate)
}

// evaluateSLO records where an objective stands against stats, which cover its
// window. With notify, a budget below the threshold is written as an event with
// the evaluation, and the relay tells the subscriptions.
func (e *SLOEvaluator) evaluateSLO(
	ctx context.Context, slo domain.JobSLO, stats *store.JobHealthStats, now time.Time, notify bool,
) error {
	if stats == nil {
		return nil
	}
	if !hasSLOData(slo.Metric, stats) {
		return nil
	}

	currentValue := metricValue(slo.Metric, stats)
	budget := CalculateErrorBudget(currentValue, slo.Target, slo.Metric)

	eval := &domain.JobSLOEvaluation{
		ID:              domain.NewIDString(),
		SLOID:           slo.ID,
		CurrentValue:    currentValue,
		BudgetRemaining: budget,
		EvaluatedAt:     now,
	}

	scope, err := store.NewProjectScope(slo.ProjectID)
	if err != nil {
		return fmt.Errorf("record evaluation: %w", err)
	}
	low := budgetBelowWarning(budget)
	var warning *store.SLOBudgetWarning
	// Only a success rate objective warns subscribers. A latency objective
	// records its budget and is logged below.
	if low && notify && slo.Metric == domain.SLOMetricSuccessRate {
		warning = &store.SLOBudgetWarning{
			SLOID: slo.ID, JobID: slo.JobID, Metric: slo.Metric, Target: slo.Target,
			CurrentValue: currentValue, BudgetRemaining: budget,
		}
	}
	err = e.store.RecordSLOEvaluation(ctx, scope, eval, warning)
	if errors.Is(err, store.ErrJobSLONotFound) {
		// The objective was deleted after it was listed.
		return nil
	}
	if err != nil {
		return fmt.Errorf("record evaluation: %w", err)
	}

	if low {
		e.logger.Warn("slo budget depleting",
			"slo_id", slo.ID,
			"job_id", slo.JobID,
			"metric", slo.Metric,
			"target", slo.Target,
			"current", currentValue,
			"budget_remaining", budget,
		)
	}

	return nil
}

func hasSLOData(metric string, stats *store.JobHealthStats) bool {
	if stats == nil || stats.TotalRuns == 0 {
		return false
	}
	switch metric {
	case domain.SLOMetricSuccessRate, domain.SLOMetricP95LatencySecs, domain.SLOMetricP99LatencySecs:
		return true
	default:
		return false
	}
}

func metricValue(metric string, stats *store.JobHealthStats) float64 {
	switch metric {
	case domain.SLOMetricSuccessRate:
		// SuccessRate from the health stats is a percentage (0-100);
		// CalculateErrorBudget expects a fraction (0-1).
		const percent = 100.0
		return stats.SuccessRate / percent
	case domain.SLOMetricP95LatencySecs:
		return stats.P95DurationSecs
	case domain.SLOMetricP99LatencySecs:
		return stats.P99DurationSecs
	default:
		return 0
	}
}

// CalculateErrorBudget computes the remaining error budget as a fraction [0, 1].
// For success_rate: budget = 1 - ((1 - current) / (1 - target))
// For latency: budget = 1 - (current / target), where lower is better.
func CalculateErrorBudget(current, target float64, metric string) float64 {
	if math.IsNaN(current) || math.IsNaN(target) || math.IsInf(current, 0) || math.IsInf(target, 0) {
		return 0.0
	}
	switch metric {
	case domain.SLOMetricSuccessRate:
		if target >= 1.0 {
			if current >= 1.0 {
				return 1.0
			}
			return 0.0
		}
		budget := 1.0 - ((1.0 - current) / (1.0 - target))
		return math.Max(0, math.Min(1, budget))

	case domain.SLOMetricP95LatencySecs, domain.SLOMetricP99LatencySecs:
		if target <= 0 {
			return 1.0
		}
		budget := 1.0 - (current / target)
		return math.Max(0, math.Min(1, budget))

	default:
		return 1.0
	}
}
