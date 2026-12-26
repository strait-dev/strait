package scheduler

import (
	"context"
	"maps"
	"slices"
	"sync"
	"time"

	"strait/internal/domain"
)

const (
	// sloWakeDelay is how long wakes are gathered before the jobs they named are
	// evaluated.
	sloWakeDelay = 15 * time.Second
	// sloWakeLimit bounds the jobs held between evaluations. A job past it waits
	// for the timer.
	sloWakeLimit = 10_000
)

// sloWake holds the jobs due an early evaluation.
type sloWake struct {
	mu     sync.Mutex
	jobs   map[string]struct{}
	signal chan struct{}
	delay  time.Duration
}

func newSLOWake() sloWake {
	return sloWake{signal: make(chan struct{}, 1), delay: sloWakeDelay}
}

// Wake asks Run to evaluate the job's objectives before the next timer. It never
// blocks. The timer evaluates every objective regardless, so a lost wake only
// delays one.
func (e *SLOEvaluator) Wake(jobID string) {
	if jobID == "" {
		return
	}
	e.wake.mu.Lock()
	if e.wake.jobs == nil {
		e.wake.jobs = make(map[string]struct{})
	}
	if len(e.wake.jobs) < sloWakeLimit {
		e.wake.jobs[jobID] = struct{}{}
	}
	e.wake.mu.Unlock()

	select {
	case e.wake.signal <- struct{}{}:
	default:
	}
}

// evaluateWoken evaluates the objectives of the jobs woken since the last call.
// It warns only for an objective whose last evaluation was not already below the
// threshold: a busy job is woken every few seconds, and the repeated warning
// stays on the timer.
//
//nolint:gocognit,gocyclo,cyclop,maintidx // batch and single-job fallback stay together
func (e *SLOEvaluator) evaluateWoken(ctx context.Context) error {
	e.wake.mu.Lock()
	jobs := slices.Sorted(maps.Keys(e.wake.jobs))
	e.wake.jobs = nil
	e.wake.mu.Unlock()

	var (
		slos   []domain.JobSLO
		warned []bool
	)
	type sloBatchLister interface {
		ListJobSLOsByJobIDs(ctx context.Context, jobIDs []string) ([]domain.JobSLOStatus, error)
	}
	loaded := false
	if batch, ok := e.store.(sloBatchLister); ok {
		objectives, err := batch.ListJobSLOsByJobIDs(ctx, jobs)
		if err != nil {
			e.logger.Warn("list slos for early evaluation in one batch; trying one job at a time", "jobs", len(jobs), "error", err)
		} else {
			loaded = true
			for i := range objectives {
				objective := &objectives[i]
				slos = append(slos, objective.JobSLO)
				warned = append(warned, objective.BudgetRemaining != nil && budgetBelowWarning(*objective.BudgetRemaining))
			}
		}
	}
	if !loaded {
		for _, jobID := range jobs {
			if err := ctx.Err(); err != nil {
				return err
			}
			objectives, err := e.store.ListJobSLOs(ctx, jobID)
			if err != nil {
				e.logger.Warn("list slos for early evaluation", "job_id", jobID, "error", err)
				continue
			}
			for i := range objectives {
				objective := &objectives[i]
				slos = append(slos, objective.JobSLO)
				warned = append(warned, objective.BudgetRemaining != nil && budgetBelowWarning(*objective.BudgetRemaining))
			}
		}
	}
	if len(slos) == 0 {
		return nil
	}

	now := time.Now()
	stats, err := e.readStats(ctx, slos, now)
	if err != nil {
		return err
	}
	for i, slo := range slos {
		if err := ctx.Err(); err != nil {
			return err
		}
		//nolint:nilaway // warned grows in step with slos, and a non-empty slos has stats
		if err := e.evaluateSLO(ctx, slo, stats[i], now, !warned[i]); err != nil {
			e.logger.Warn("slo evaluation failed", "slo_id", slo.ID, "job_id", slo.JobID, "error", err)
		}
	}
	return nil
}
