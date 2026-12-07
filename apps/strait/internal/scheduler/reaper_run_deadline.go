package scheduler

import (
	"context"
	"log/slog"
	"time"

	"strait/internal/domain"
	"strait/internal/store"

	"go.opentelemetry.io/otel"
)

// runDeadlineStore is what the run timeout pass needs. A reaper whose store
// lacks it enforces no run timeout.
type runDeadlineStore interface {
	ListRunsPastDeadline(ctx context.Context) ([]domain.JobRun, error)
	CancelRunDescendants(ctx context.Context, parentID string, finishedAt time.Time, reason string) (int64, error)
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

	for _, run := range runs {
		from := run.Status
		now := time.Now()
		if err := r.store.UpdateRunStatus(ctx, run.ID, from, domain.RunStateTimedOut, map[string]any{
			"finished_at":   now,
			"next_retry_at": nil,
			"error":         "run timeout exceeded",
		}); err != nil {
			slog.Error("failed to time out run", "run_id", run.ID, "job_id", run.JobID, "from_status", from, "error", err)
			continue
		}
		if _, err := deadlines.CancelRunDescendants(ctx, run.ID, now, "parent run timed out"); err != nil {
			slog.Error("failed to cancel children of a timed out run", "run_id", run.ID, "error", err)
		}
		run.Status = domain.RunStateTimedOut
		r.notifyWorkflowCallback(ctx, &run)

		slog.Warn("run timed out", "run_id", run.ID, "job_id", run.JobID, "from_status", from)
	}
}
