package store

import (
	"context"
	"fmt"
	"time"

	"strait/internal/domain"

	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel"
)

// MarkApprovalStepWaiting puts an approval step in `waiting` and creates its
// approval row in one transaction, so a run never waits on an approval that
// does not exist.
func (q *Queries) MarkApprovalStepWaiting(
	ctx context.Context,
	stepRunID string,
	startedAt time.Time,
	approval *domain.WorkflowStepApproval,
) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.MarkApprovalStepWaiting")
	defer span.End()

	apply := func(txQ *Queries) error {
		if err := txQ.UpdateStepRunStatus(ctx, stepRunID, domain.StepWaiting, map[string]any{"started_at": startedAt}); err != nil {
			return fmt.Errorf("set approval step waiting: %w", err)
		}
		if err := txQ.CreateWorkflowStepApproval(ctx, approval); err != nil {
			return fmt.Errorf("create workflow step approval: %w", err)
		}
		return nil
	}
	if _, ok := q.db.(TxBeginner); !ok {
		return apply(q)
	}
	return q.withTx(ctx, apply)
}

// ListWorkflowRunsMissingAdvance returns running pipeline runs that stopped
// moving although a step can still move them: a step that ended and was never
// counted for its dependents, or a ready step that nobody started while nothing
// else in the run is in flight. A step advances its run in the transaction that
// ends it, so this only finds runs touched outside that path. grace keeps it
// clear of a run that is being advanced right now.
func (q *Queries) ListWorkflowRunsMissingAdvance(ctx context.Context, grace time.Duration, limit int) ([]string, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListWorkflowRunsMissingAdvance")
	defer span.End()

	if limit <= 0 {
		limit = 100
	}
	rows, err := q.db.Query(ctx, `
		SELECT wsr.workflow_run_id
		FROM workflow_step_runs wsr
		JOIN workflow_runs wr ON wr.id = wsr.workflow_run_id
		WHERE NOT wsr.advanced
		  AND wsr.status IN ('completed', 'failed', 'skipped', 'canceled')
		  AND wr.status = 'running'
		  AND wsr.finished_at < NOW() - make_interval(secs => $1)
		UNION
		SELECT ready.workflow_run_id
		FROM workflow_step_runs ready
		JOIN workflow_runs wr ON wr.id = ready.workflow_run_id
		WHERE ready.status IN ('pending', 'waiting')
		  AND ready.deps_completed >= ready.deps_required
		  AND ready.started_at IS NULL
		  AND ready.created_at < NOW() - make_interval(secs => $1)
		  AND wr.status = 'running'
		  AND NOT EXISTS (
		      SELECT 1 FROM workflow_step_runs busy
		      WHERE busy.workflow_run_id = ready.workflow_run_id
		        AND (busy.status = 'running'
		             OR (busy.status = 'waiting' AND busy.started_at IS NOT NULL)
		             OR busy.finished_at >= NOW() - make_interval(secs => $1))
		  )
		LIMIT $2`, grace.Seconds(), limit)
	if err != nil {
		return nil, fmt.Errorf("list workflow runs missing advance: %w", err)
	}
	out, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return nil, fmt.Errorf("scan workflow run missing advance: %w", err)
	}
	return out, nil
}

// ApprovalStepMissingApproval is a step that waits with no approval row and no
// event trigger, so nothing can ever settle it.
type ApprovalStepMissingApproval struct {
	StepRunID     string
	WorkflowRunID string
}

// ListWaitingStepRunsWithoutWait returns steps that have been `waiting` longer
// than grace with neither an approval row nor an event trigger. Both an
// approval step and a cost gate write one of them before or with the status
// change, so a step in this state lost its wait row.
func (q *Queries) ListWaitingStepRunsWithoutWait(ctx context.Context, grace time.Duration, limit int) ([]ApprovalStepMissingApproval, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListWaitingStepRunsWithoutWait")
	defer span.End()

	if limit <= 0 {
		limit = 100
	}
	rows, err := q.db.Query(ctx, `
		SELECT wsr.id, wsr.workflow_run_id
		FROM workflow_step_runs wsr
		JOIN workflow_runs wr ON wr.id = wsr.workflow_run_id
		WHERE wsr.status = 'waiting'
		  AND wr.status = 'running'
		  AND wsr.started_at IS NOT NULL
		  AND wsr.started_at < NOW() - make_interval(secs => $1)
		  AND NOT EXISTS (
		      SELECT 1 FROM workflow_step_approvals wsa WHERE wsa.workflow_step_run_id = wsr.id
		  )
		  AND NOT EXISTS (
		      SELECT 1 FROM event_triggers et WHERE et.workflow_step_run_id = wsr.id
		  )
		ORDER BY wsr.started_at ASC
		LIMIT $2`, grace.Seconds(), limit)
	if err != nil {
		return nil, fmt.Errorf("list waiting step runs without wait: %w", err)
	}
	defer rows.Close()

	out := make([]ApprovalStepMissingApproval, 0, 8)
	for rows.Next() {
		var s ApprovalStepMissingApproval
		if err := rows.Scan(&s.StepRunID, &s.WorkflowRunID); err != nil {
			return nil, fmt.Errorf("scan waiting step run without wait: %w", err)
		}
		out = append(out, s)
	}
	return out, rows.Err()
}

// ReopenWaitingStepRun puts a `waiting` step back to `pending` so the engine
// starts it again. It is a no-op when the step has moved on.
func (q *Queries) ReopenWaitingStepRun(ctx context.Context, id string) (bool, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ReopenWaitingStepRun")
	defer span.End()

	tag, err := q.db.Exec(ctx, `
		UPDATE workflow_step_runs
		SET status = 'pending', started_at = NULL
		WHERE id = $1
		  AND status = 'waiting'
		  AND NOT EXISTS (SELECT 1 FROM workflow_step_approvals WHERE workflow_step_run_id = $1)
		  AND NOT EXISTS (SELECT 1 FROM event_triggers WHERE workflow_step_run_id = $1)`, id)
	if err != nil {
		return false, fmt.Errorf("reopen waiting step run: %w", err)
	}
	return tag.RowsAffected() == 1, nil
}
