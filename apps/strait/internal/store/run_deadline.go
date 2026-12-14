package store

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"go.opentelemetry.io/otel"

	"strait/internal/dbscan"
)

// maxRunDescendantDepth bounds the walk from a run to its descendants.
const maxRunDescendantDepth = 20

// CancelRunDescendants cancels every unfinished run below parentID: its children, theirs, and so
// on, including those under a child that already finished. A child can belong to another project
// than its parent, so the walk follows the parent link alone.
func (q *Queries) CancelRunDescendants(ctx context.Context, parentID string, finishedAt time.Time, reason string) (int64, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CancelRunDescendants")
	defer span.End()

	return q.cancelDescendantsOf(ctx, []string{parentID}, finishedAt, reason)
}

// CancelDescendantsOfRuns is CancelRunDescendants for many parents in one statement.
func (q *Queries) CancelDescendantsOfRuns(ctx context.Context, parentIDs []string, finishedAt time.Time, reason string) (int64, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CancelDescendantsOfRuns")
	defer span.End()

	if len(parentIDs) == 0 {
		return 0, nil
	}
	return q.cancelDescendantsOf(ctx, parentIDs, finishedAt, reason)
}

func (q *Queries) cancelDescendantsOf(ctx context.Context, parentIDs []string, finishedAt time.Time, reason string) (int64, error) {
	query := moveRunsSQL(
		// A pipeline run is canceled by its own writer, so the walk does not enter one.
		//
		// run-kinds: job, workflow, agent, external. The walk leaves out a pipeline run.
		`SELECT id FROM runs WHERE id IN (
			WITH RECURSIVE descendants AS (
				SELECT c.id, 1 AS depth FROM runs c WHERE c.parent_run_id = ANY($3::uuid[]) AND c.kind <> 'pipeline'
				UNION ALL
				SELECT c.id, d.depth + 1 FROM runs c JOIN descendants d ON c.parent_run_id = d.id
				WHERE d.depth < $4::int AND c.kind <> 'pipeline'
			)
			SELECT id FROM descendants
		) AND state IN `+runUnfinishedStates+` ORDER BY id FOR UPDATE`,
		runCancelSet,
		`SELECT count(*) FROM moved`,
	)
	var count int64
	if err := q.db.QueryRow(ctx, query, finishedAt, reason, parentIDs, maxRunDescendantDepth).Scan(&count); err != nil {
		return 0, fmt.Errorf("cancel run descendants: %w", err)
	}
	return count, nil
}

// RecordLateRunResult keeps what a call answered after its run was canceled or timed out. The run
// does not change. It reports false when the run ended another way or already holds one.
func (q *Queries) RecordLateRunResult(ctx context.Context, scope ProjectScope, runID string, attempt int, late json.RawMessage) (bool, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.RecordLateRunResult")
	defer span.End()

	q, _, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return false, fmt.Errorf("record late run result: %w", err)
	}

	// run-kinds: job, workflow, agent, external. A claim, a run token or the job run of a step names it.
	const query = `
WITH kept AS (
	UPDATE run_attempts a SET late_result = $4::jsonb
	FROM runs r
	WHERE r.id = a.run_id AND r.id = $1::uuid AND r.project_id = $2::uuid
	  AND r.state IN ('canceled', 'timed_out')
	  AND a.attempt_number = $3 AND a.late_result IS NULL
	RETURNING a.run_id, a.attempt_number
),
noted AS (
	INSERT INTO run_events (run_id, type, level, message, data)
	SELECT run_id, 'late_result', 'warn', 'a result arrived after the run ended and was ignored',
	       jsonb_build_object('attempt', attempt_number)
	FROM kept
)
SELECT count(*) FROM kept`

	var kept int
	if err := q.db.QueryRow(ctx, query, runID, scope.ProjectID(), attempt, dbscan.NilIfEmptyRawMessage(late)).Scan(&kept); err != nil {
		return false, fmt.Errorf("record late run result: %w", err)
	}
	return kept > 0, nil
}
