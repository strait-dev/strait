package store

import (
	"context"
	"fmt"

	"go.opentelemetry.io/otel"
)

// runChildrenLockTimeout bounds the wait behind another child of the same
// parent being created.
const runChildrenLockTimeout = "2500ms"

// CountChildRunsForUpdate holds off other children of the parent until the
// caller's transaction ends and returns how many it has spawned and continued
// into. Each kind is counted no further than atMost, which is all a cap needs.
// The scope names the parent's project: a child spawned into another project
// counts too.
//
// It also locks the parent's child counter, which the end of an awaited child
// takes before the parent row. A spawn takes it first, then the parent row, so
// the two cannot deadlock.
func (q *Queries) CountChildRunsForUpdate(ctx context.Context, scope ProjectScope, parentRunID string, atMost int) (int, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CountChildRunsForUpdate")
	defer span.End()

	q, projectID, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return 0, fmt.Errorf("count child runs: %w", err)
	}
	if _, err := q.db.Exec(ctx, "SET LOCAL lock_timeout = '"+runChildrenLockTimeout+"'"); err != nil {
		return 0, fmt.Errorf("count child runs: set lock timeout: %w", err)
	}
	if _, err := q.db.Exec(ctx,
		`SELECT pg_advisory_xact_lock(hashtextextended('run-children:' || $1::text, 0))`, parentRunID); err != nil {
		return 0, fmt.Errorf("count child runs: lock parent: %w", ClassifyDBError(err))
	}
	if _, err := q.db.Exec(ctx, `
		INSERT INTO run_child_waits (run_id)
		SELECT id FROM runs WHERE id = $1 AND project_id = $2
		ON CONFLICT (run_id) DO UPDATE SET run_id = EXCLUDED.run_id`,
		parentRunID, projectID); err != nil {
		return 0, fmt.Errorf("count child runs: lock child counter: %w", ClassifyDBError(err))
	}

	// A new statement, so that it sees the children committed while this one
	// waited for the lock.
	var children int
	if err := q.db.QueryRow(ctx, `
		SELECT count(*) FROM (
			(SELECT 1 FROM runs WHERE parent_run_id = $1 LIMIT $3)
			UNION ALL
			(SELECT 1 FROM runs WHERE continued_from_run_id = $1 LIMIT $3)
		) child
		WHERE EXISTS (SELECT 1 FROM runs WHERE id = $1 AND project_id = $2)`,
		parentRunID, projectID, atMost).Scan(&children); err != nil {
		return 0, fmt.Errorf("count child runs: %w", err)
	}
	return children, nil
}

// AwaitRunChild counts one more child the current wait of a run is for: the end
// of the last one queues the run. It does nothing to a run that is not waiting,
// and a count an earlier wait left is dropped. The caller creates the child and
// the event the run waits on for it in the same transaction.
func (q *Queries) AwaitRunChild(ctx context.Context, runID string) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.AwaitRunChild")
	defer span.End()

	if _, err := q.db.Exec(ctx, `
		INSERT INTO run_child_waits AS c (run_id, remaining_children, awaiting_generation)
		SELECT id, 1, ready_generation FROM runs WHERE id = $1 AND state = 'waiting'
		ON CONFLICT (run_id) DO UPDATE SET
			remaining_children = CASE WHEN c.awaiting_generation = EXCLUDED.awaiting_generation
			                          THEN c.remaining_children + 1 ELSE 1 END,
			awaiting_generation = EXCLUDED.awaiting_generation`, runID); err != nil {
		return fmt.Errorf("await run child: %w", ClassifyDBError(err))
	}
	return nil
}
