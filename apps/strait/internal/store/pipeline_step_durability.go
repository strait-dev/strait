package store

import (
	"context"
	"fmt"
	"time"

	"github.com/samber/lo"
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
		      SELECT 1 FROM run_waits et WHERE et.pipeline_step_run_id = wsr.id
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

// ReleaseApprovedStepRuns takes steps of a run out of the wait for the approval of their cost. They
// then wait as a step that a limit of the run holds back does, with no start time, until the engine
// starts them. The caller holds the lock of the run.
func (q *Queries) ReleaseApprovedStepRuns(ctx context.Context, scope ProjectScope, pipelineRunID string, stepRunIDs []string) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ReleaseApprovedStepRuns")
	defer span.End()

	q, projectID, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return fmt.Errorf("release approved step runs: %w", err)
	}
	if _, err := q.db.Exec(ctx, `
		UPDATE pipeline_step_runs SET started_at = NULL
		WHERE pipeline_run_id = $1 AND id = ANY($2::uuid[]) AND status = 'waiting' AND `+stepRunOfProject("$1", "$3"),
		pipelineRunID, stepRunIDs, projectID); err != nil {
		return fmt.Errorf("release approved step runs: %w", err)
	}
	return nil
}

// ReopenWaitingStepRuns does what ReopenWaitingStepRun does for each of ids, in
// one statement, and returns the IDs it reopened. Each step keeps its status
// `waiting` and loses its start time.
func (q *Queries) ReopenWaitingStepRuns(ctx context.Context, ids []string) ([]string, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ReopenWaitingStepRuns")
	defer span.End()

	ids = lo.Compact(lo.Uniq(ids))
	if len(ids) == 0 {
		return nil, nil
	}
	rows, err := q.db.Query(ctx, `
		UPDATE pipeline_step_runs s
		SET started_at = NULL
		WHERE s.id = ANY($1::uuid[])
		  AND s.status = 'waiting' AND s.started_at IS NOT NULL
		  AND NOT EXISTS (
			SELECT 1 FROM runs r JOIN approvals a ON a.project_id = r.project_id AND a.run_id = r.id
			WHERE r.id = s.pipeline_run_id AND r.kind = 'pipeline' AND a.pipeline_step_run_id = s.id)
		  AND NOT EXISTS (SELECT 1 FROM run_waits WHERE pipeline_step_run_id = s.id)
		RETURNING s.id::text`, ids)
	if err != nil {
		return nil, fmt.Errorf("reopen waiting step runs: %w", err)
	}
	defer rows.Close()
	var reopened []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, fmt.Errorf("reopen waiting step runs: scan: %w", err)
		}
		reopened = append(reopened, id)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("reopen waiting step runs: %w", err)
	}
	return reopened, nil
}

// ReopenWaitingStepRun clears the start time of a `waiting` step that lost its
// wait, so the engine starts it again and writes the wait again. The step keeps
// its status: it waits for its start as a step a limit of the run holds back
// does, and `waiting` to `pending` is no move of the step table. It is a no-op
// when the step has moved on or has its wait.
func (q *Queries) ReopenWaitingStepRun(ctx context.Context, id string) (bool, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ReopenWaitingStepRun")
	defer span.End()

	tag, err := q.db.Exec(ctx, `
		UPDATE pipeline_step_runs s
		SET started_at = NULL
		WHERE s.id = $1
		  AND s.status = 'waiting' AND s.started_at IS NOT NULL
		  AND NOT EXISTS (
			SELECT 1 FROM runs r JOIN approvals a ON a.project_id = r.project_id AND a.run_id = r.id
			WHERE r.id = s.pipeline_run_id AND r.kind = 'pipeline' AND a.pipeline_step_run_id = s.id)
		  AND NOT EXISTS (SELECT 1 FROM run_waits WHERE pipeline_step_run_id = $1)`, id)
	if err != nil {
		return false, fmt.Errorf("reopen waiting step run: %w", err)
	}
	return tag.RowsAffected() == 1, nil
}
