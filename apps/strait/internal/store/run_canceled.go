package store

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel"
)

// ListCanceledRunIDs returns which of runIDs are canceled. An executor asks for
// the runs it holds, which cross projects.
func (q *Queries) ListCanceledRunIDs(ctx context.Context, system SystemScope, runIDs []string) ([]string, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListCanceledRunIDs")
	defer span.End()

	if err := bindSystemScope(system); err != nil {
		return nil, fmt.Errorf("list canceled runs: %w", err)
	}
	rows, err := q.db.Query(ctx, `SELECT id FROM runs WHERE id = ANY($1::uuid[]) AND state = 'canceled'`, runIDs)
	if err != nil {
		return nil, fmt.Errorf("list canceled runs: %w", err)
	}
	ids, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return nil, fmt.Errorf("list canceled runs: %w", err)
	}
	return ids, nil
}

// HasAbortedWorkerTask reports whether this assignment was given to the worker
// and closed without an answer, which is what ending the call leaves behind.
func (q *Queries) HasAbortedWorkerTask(ctx context.Context, scope ProjectScope, taskID, workerID, runID string, attempt int) (bool, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.HasAbortedWorkerTask")
	defer span.End()

	projectID, _, err := bindScope(ctx, scope)
	if err != nil {
		return false, fmt.Errorf("find aborted worker task: %w", err)
	}
	var found bool
	if err := q.db.QueryRow(ctx,
		`SELECT EXISTS (
			SELECT 1 FROM worker_tasks
			WHERE id = $1 AND worker_id = $2 AND project_id = $3 AND run_id = $4
			  AND attempt = $5 AND status = 'failed' AND result_received_at IS NULL)`,
		taskID, workerID, projectID, runID, attempt,
	).Scan(&found); err != nil {
		return false, fmt.Errorf("find aborted worker task: %w", err)
	}
	return found, nil
}
