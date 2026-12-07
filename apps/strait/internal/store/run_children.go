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
