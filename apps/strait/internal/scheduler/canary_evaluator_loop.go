package scheduler

import (
	"context"
	"time"
)

// canaryEvaluationInterval is how often due workflow canaries are looked for.
const canaryEvaluationInterval = 30 * time.Second

// CanaryEvaluator promotes or rolls back the workflow canaries that are due.
type CanaryEvaluator interface {
	Evaluate(ctx context.Context) error
}

// CanaryJob promotes and rolls back due canaries. It needs no leader: every
// move the evaluator makes is written only over the canary as it was read.
func CanaryJob(evaluator CanaryEvaluator) Job {
	return Job{Name: "canary_evaluator", Interval: canaryEvaluationInterval, Pass: evaluator.Evaluate}
}
