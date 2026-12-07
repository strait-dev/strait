package scheduler

import (
	"context"
	"log/slog"
	"time"

	"strait/internal/domain"
	"strait/internal/store"

	"github.com/samber/lo"
	"go.opentelemetry.io/otel"
)

// runDeadlineStore is what the run timeout pass needs. A reaper whose store
// lacks it enforces no run timeout.
type runDeadlineStore interface {
	ListRunsPastDeadline(ctx context.Context) ([]domain.JobRun, error)
	CancelDescendantsOfRuns(ctx context.Context, parentIDs []string, finishedAt time.Time, reason string) (int64, error)
}

var _ runDeadlineStore = (*store.Queries)(nil)

// reapRunDeadlines ends the runs whose run timeout passed, wherever they wait:
// queued between attempts, running, waiting or paused.
func (r *Reaper) reapRunDeadlines(ctx context.Context) {
	deadlines, ok := r.store.(runDeadlineStore)
	if !ok {
		return
	}
	ctx, span := otel.Tracer("strait").Start(ctx, "reaper.ReapRunDeadlines")
	defer span.End()
	const operation = "reap_run_deadlines"

	runs, err := deadlines.ListRunsPastDeadline(ctx)
	if err != nil {
		slog.Error("failed to list runs past their run timeout", "error", err)
		r.recordOperation(ctx, operation, "error")
		return
	}
	r.recordOperation(ctx, operation, "success")

	now := time.Now()
	results := r.moveRuns(ctx, operation, lo.Map(runs, func(run domain.JobRun, _ int) store.RunMove {
		return store.RunMove{
			RunID: run.ID, From: run.Status, To: domain.RunStateTimedOut,
			Fields: map[string]any{"finished_at": now, "next_retry_at": nil, "error": "run timeout exceeded"},
		}
	}))
	var timedOut []*domain.JobRun
	for i := range results {
		run := &runs[i]
		if err := results[i]; err != nil {
			slog.Error("failed to time out run", "run_id", run.ID, "job_id", run.JobID, "from_status", run.Status, "error", err)
			continue
		}
		slog.Warn("run timed out", "run_id", run.ID, "job_id", run.JobID, "from_status", run.Status)
		run.Status = domain.RunStateTimedOut
		timedOut = append(timedOut, run)
	}
	if len(timedOut) == 0 {
		return
	}
	parents := lo.Map(timedOut, func(run *domain.JobRun, _ int) string { return run.ID })
	if _, err := deadlines.CancelDescendantsOfRuns(ctx, parents, now, "parent run timed out"); err != nil {
		slog.Error("failed to cancel children of timed out runs", "run_ids", parents, "error", err)
	}
	for _, run := range timedOut {
		r.notifyWorkflowCallback(ctx, run)
	}
}
