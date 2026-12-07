package scheduler

import (
	"context"
	"log/slog"
	"time"
)

// canaryEvaluationInterval is how often due workflow canaries are looked for.
const canaryEvaluationInterval = 30 * time.Second

// CanaryEvaluator promotes or rolls back the workflow canaries that are due.
type CanaryEvaluator interface {
	Evaluate(ctx context.Context) error
}

// WithCanaryEvaluator enables automatic canary promotion and rollback.
func WithCanaryEvaluator(evaluator CanaryEvaluator) SchedulerOption {
	return func(s *Scheduler) {
		s.canaryEvaluator = evaluator
	}
}

// runCanaryEvaluator needs no leader: every move the evaluator makes is written
// only over the canary as it was read.
func (s *Scheduler) runCanaryEvaluator(ctx context.Context) {
	ticker := time.NewTicker(canaryEvaluationInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			runSchedulerCycleCheckIn(ctx, canaryEvaluationInterval, func() {
				if err := s.canaryEvaluator.Evaluate(ctx); err != nil {
					slog.Warn("canary evaluation failed", "error", err)
				}
			})
		}
	}
}
