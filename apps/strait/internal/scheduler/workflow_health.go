package scheduler

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"strait/internal/store"
)

// The health of code-first workflow runs: how many are stuck and why, how many the hold policy paused, and how
// large the journal is. The housekeeping pass of the reaper samples it once a minute, and the gauges report the
// last sample while it is fresh. Housekeeping runs on whichever process holds its lock, so a process that lost the
// lock stops reporting once its sample is stale, and the alerts read the max over the processes that still report.

const (
	// workflowHealthEvery is the least time between two samples.
	workflowHealthEvery = time.Minute
	// workflowStuckAfter is how long a run is past the time it should have moved before it counts as stuck. It is
	// longer than the longest backoff of a run whose version is gone (60 s) and than the lease sweep takes.
	workflowStuckAfter = 15 * time.Minute
	// workflowHealthFresh is how long a sample is reported: a few passes, so a slow pass does not drop it.
	workflowHealthFresh = 5 * time.Minute
)

// WorkflowHealthSampler reads the health of the workflow runs of every project.
type WorkflowHealthSampler interface {
	SampleWorkflowHealth(ctx context.Context, stuckAfter time.Duration) (store.WorkflowHealth, error)
}

// WithWorkflowHealth lets the reaper sample the health of workflow runs for the metrics.
func (r *Reaper) WithWorkflowHealth(sampler WorkflowHealthSampler) *Reaper {
	r.workflowHealth, r.workflowHealthLast = sampler, lastWorkflowHealth
	workflowHealthGauges()
	return r
}

// WithWorkflowHealth lets the reaper sample the health of workflow runs for the metrics.
func WithWorkflowHealth(sampler WorkflowHealthSampler) SchedulerOption {
	return func(s *Scheduler) {
		if s.reaper != nil {
			s.reaper.WithWorkflowHealth(sampler)
		}
	}
}

// monitorWorkflows takes a sample when the last one is older than workflowHealthEvery. Only the housekeeping pass
// calls it, one at a time.
func (r *Reaper) monitorWorkflows(ctx context.Context) {
	if r.workflowHealth == nil || r.workflowHealthLast == nil {
		return
	}
	now := time.Now()
	if !r.workflowHealthAt.IsZero() && now.Sub(r.workflowHealthAt) < workflowHealthEvery {
		return
	}
	r.workflowHealthAt = now
	const operation = "sample_workflow_health"
	health, err := r.workflowHealth.SampleWorkflowHealth(ctx, workflowStuckAfter)
	if err != nil {
		r.logger.Error("failed to sample the health of workflow runs", "error", err)
		r.recordOperation(ctx, operation, "error")
		return
	}
	r.recordOperation(ctx, operation, "success")
	r.workflowHealthLast.set(health, now)
}

// workflowHealthSample is the last sample of this process and when it was taken.
type workflowHealthSample struct {
	mu     sync.Mutex
	health store.WorkflowHealth
	at     time.Time
}

var lastWorkflowHealth = &workflowHealthSample{}

func (s *workflowHealthSample) set(health store.WorkflowHealth, at time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.health, s.at = health, at
}

// fresh returns the last sample, and false when there is none or it is older than workflowHealthFresh at now.
func (s *workflowHealthSample) fresh(now time.Time) (store.WorkflowHealth, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.at.IsZero() || now.Sub(s.at) > workflowHealthFresh {
		return store.WorkflowHealth{}, false
	}
	return s.health, true
}

var registerWorkflowHealthGauges sync.Once

// workflowHealthGauges registers the gauges once for the process.
func workflowHealthGauges() {
	registerWorkflowHealthGauges.Do(func() {
		observeWorkflowHealth(otel.Meter("strait/scheduler"), lastWorkflowHealth, time.Now)
	})
}

// observeWorkflowHealth reports the fresh sample of last at each collection. A stuck reason with no run is reported
// as zero, so its series goes back to zero and does not keep its last count.
func observeWorkflowHealth(meter metric.Meter, last *workflowHealthSample, now func() time.Time) {
	stuck, _ := meter.Int64ObservableGauge(
		"strait_workflow_runs_stuck",
		metric.WithDescription("Live workflow runs that have not moved for 15 minutes past the time they should have, by reason: queued, lease, no_wait, overdue_wait"),
	)
	held, _ := meter.Int64ObservableGauge(
		"strait_workflow_runs_held",
		metric.WithDescription("Workflow runs the hold policy paused until their code version answers again"),
	)
	heldOldest, _ := meter.Float64ObservableGauge(
		"strait_workflow_runs_held_oldest_seconds",
		metric.WithDescription("How long the workflow run held the longest has been paused by the hold policy"),
		metric.WithUnit("s"),
	)
	journalRows, _ := meter.Int64ObservableGauge(
		"strait_workflow_journal_rows",
		metric.WithDescription("Rows of the journal of workflow runs, as the planner counts them"),
	)
	journalBytes, _ := meter.Int64ObservableGauge(
		"strait_workflow_journal_bytes",
		metric.WithDescription("Size on disk of the journal of workflow runs, with its indexes"),
		metric.WithUnit("By"),
	)
	_, err := meter.RegisterCallback(func(_ context.Context, observer metric.Observer) error {
		health, ok := last.fresh(now())
		if !ok {
			return nil
		}
		for _, reason := range store.WorkflowStuckReasons() {
			observer.ObserveInt64(stuck, health.Stuck[reason], metric.WithAttributes(attribute.String("reason", reason)))
		}
		observer.ObserveInt64(held, health.Held)
		observer.ObserveFloat64(heldOldest, health.OldestHeld.Seconds())
		observer.ObserveInt64(journalRows, health.JournalRows)
		observer.ObserveInt64(journalBytes, health.JournalBytes)
		return nil
	}, stuck, held, heldOldest, journalRows, journalBytes)
	if err != nil {
		slog.Warn("workflow health metrics are not reported", "error", err)
	}
}
