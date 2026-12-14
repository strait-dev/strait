package store

import (
	"context"
	"fmt"
	"time"

	"go.opentelemetry.io/otel"
)

// ApprovalStepMissingApproval is a step that waits with no approval row and no
// event trigger, so nothing can ever settle it.
type ApprovalStepMissingApproval struct {
	StepRunID     string
	PipelineRunID string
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
		SELECT wsr.id, wsr.pipeline_run_id
		FROM pipeline_step_runs wsr
		JOIN runs wr ON wr.id = wsr.pipeline_run_id AND wr.kind = 'pipeline'
		WHERE wsr.status = 'waiting'
		  AND wr.state = 'running'
		  AND wsr.started_at IS NOT NULL
		  AND wsr.started_at < NOW() - make_interval(secs => $1)
		  AND NOT EXISTS (
		      SELECT 1 FROM approvals a
		      WHERE a.project_id = wr.project_id AND a.run_id = wr.id AND a.pipeline_step_run_id = wsr.id
		  )
		  AND NOT EXISTS (
		      SELECT 1 FROM event_triggers et WHERE et.pipeline_step_run_id = wsr.id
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
		if err := rows.Scan(&s.StepRunID, &s.PipelineRunID); err != nil {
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
		UPDATE pipeline_step_runs s
		SET status = 'pending', started_at = NULL
		WHERE s.id = $1
		  AND s.status = 'waiting'
		  AND NOT EXISTS (
			SELECT 1 FROM runs r JOIN approvals a ON a.project_id = r.project_id AND a.run_id = r.id
			WHERE r.id = s.pipeline_run_id AND r.kind = 'pipeline' AND a.pipeline_step_run_id = s.id)
		  AND NOT EXISTS (SELECT 1 FROM event_triggers WHERE pipeline_step_run_id = $1)`, id)
	if err != nil {
		return false, fmt.Errorf("reopen waiting step run: %w", err)
	}
	return tag.RowsAffected() == 1, nil
}
