package store

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel"
)

// WorkflowStepTimes is when a step of a workflow run began, ended and goes on. A time that is not known is nil.
type WorkflowStepTimes struct {
	// StartedAt is when the first try of the step began, or when its wait opened.
	StartedAt *time.Time
	// FinishedAt is when the step completed or failed for good.
	FinishedAt *time.Time
	// NextTryAt is when a failed step with tries left runs again.
	NextTryAt *time.Time
	// WaitUntil is when an open sleep ends, or an open wait times out.
	WaitUntil *time.Time
}

// workflowStepTimesSQL reads the times of steps of one run. saved_at is the end of a step that its own save ended.
// A step that waited was saved when the wait opened, and its row keeps that time, so its end is when its wait closed.
// A step that waited for its branches has no wait of its own, and so no known end.
const workflowStepTimesSQL = `
SELECT s.step_key, s.started_at,
	CASE WHEN s.state NOT IN ('completed', 'failed') THEN NULL
		ELSE COALESCE(w.closed_at, CASE WHEN s.resolved_seq IS NULL THEN s.saved_at END) END,
	CASE WHEN s.state = 'running' THEN s.next_try_at END,
	CASE WHEN s.state = 'waiting' THEN w.due_at END
FROM workflow_run_steps s
LEFT JOIN LATERAL (
	SELECT max(o.closed_at) AS closed_at, min(o.due_at) FILTER (WHERE o.state = 'open') AS due_at
	FROM workflow_run_waits o WHERE o.run_id = s.run_id AND o.step_key = s.step_key
) w ON true
WHERE s.run_id = $1::uuid AND s.project_id = $2::uuid AND s.step_key = ANY($3::uuid[])`

// ReadWorkflowStepTimes returns the times of the steps named of a run of the scope, by step key. The journal that a
// call reads leaves them out, because the code of a workflow never sees them.
func (q *Queries) ReadWorkflowStepTimes(ctx context.Context, scope ProjectScope, runID string, keys []uuid.UUID) (map[uuid.UUID]WorkflowStepTimes, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ReadWorkflowStepTimes")
	defer span.End()

	if len(keys) == 0 {
		return map[uuid.UUID]WorkflowStepTimes{}, nil
	}
	q, projectID, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return nil, fmt.Errorf("read workflow step times: %w", err)
	}
	rows, err := q.db.Query(ctx, workflowStepTimesSQL, runID, projectID, keys)
	if err != nil {
		return nil, fmt.Errorf("read workflow step times: %w", err)
	}
	times := make(map[uuid.UUID]WorkflowStepTimes, len(keys))
	var (
		key uuid.UUID
		t   WorkflowStepTimes
	)
	if _, err := pgx.ForEachRow(rows, []any{&key, &t.StartedAt, &t.FinishedAt, &t.NextTryAt, &t.WaitUntil}, func() error {
		times[key] = t
		return nil
	}); err != nil {
		return nil, fmt.Errorf("read workflow step times: %w", err)
	}
	return times, nil
}
