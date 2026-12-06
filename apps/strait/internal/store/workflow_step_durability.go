package store

import (
	"context"
	"errors"
	"fmt"
	"time"

	"strait/internal/domain"

	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel"
)

// CompleteStepRunWithProgression moves a running step to a terminal status and
// writes its progression event in one transaction. The event is what advances
// the run to the step's dependents, so a kill between the two writes can no
// longer leave a completed step that nothing advances.
func (q *Queries) CompleteStepRunWithProgression(
	ctx context.Context,
	id string,
	from, to domain.StepRunStatus,
	fields map[string]any,
	workflowRunID, stepRef string,
) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CompleteStepRunWithProgression")
	defer span.End()

	apply := func(txQ *Queries) error {
		if err := txQ.UpdateStepRunStatusFrom(ctx, id, from, to, fields); err != nil {
			return err
		}
		return txQ.CreateWorkflowProgressionEvent(ctx, workflowRunID, id, stepRef, string(to))
	}
	if _, ok := q.db.(TxBeginner); !ok {
		return apply(q)
	}
	return q.withTx(ctx, apply)
}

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

// StepRunMissingProgression is a completed step of a running pipeline run that
// has no progression event, so nothing advances the run to its dependents.
type StepRunMissingProgression struct {
	StepRunID     string
	StepRef       string
	WorkflowRunID string
}

// ListStepRunsMissingProgression returns completed steps of running pipeline
// runs that have no progression event and still have a step that never
// started. grace keeps it clear of a step that is being advanced right now.
func (q *Queries) ListStepRunsMissingProgression(ctx context.Context, grace time.Duration, limit int) ([]StepRunMissingProgression, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListStepRunsMissingProgression")
	defer span.End()

	if limit <= 0 {
		limit = 100
	}
	rows, err := q.db.Query(ctx, `
		SELECT wsr.id, wsr.step_ref, wsr.workflow_run_id
		FROM workflow_step_runs wsr
		JOIN workflow_runs wr ON wr.id = wsr.workflow_run_id
		WHERE wsr.status = 'completed'
		  AND wr.status = 'running'
		  AND wsr.finished_at IS NOT NULL
		  AND wsr.finished_at < NOW() - make_interval(secs => $1)
		  AND NOT EXISTS (
		      SELECT 1 FROM workflow_progression_events wpe
		      WHERE wpe.step_run_id = wsr.id AND wpe.status = 'completed'
		  )
		  AND EXISTS (
		      SELECT 1 FROM workflow_step_runs open_step
		      WHERE open_step.workflow_run_id = wsr.workflow_run_id
		        AND open_step.status = 'pending'
		  )
		ORDER BY wsr.finished_at ASC
		LIMIT $2`, grace.Seconds(), limit)
	if err != nil {
		return nil, fmt.Errorf("list step runs missing progression: %w", err)
	}
	defer rows.Close()

	out := make([]StepRunMissingProgression, 0, 8)
	for rows.Next() {
		var s StepRunMissingProgression
		if err := rows.Scan(&s.StepRunID, &s.StepRef, &s.WorkflowRunID); err != nil {
			return nil, fmt.Errorf("scan step run missing progression: %w", err)
		}
		out = append(out, s)
	}
	return out, rows.Err()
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

// ClaimStepRunStart takes the right to start a step run that has not started.
// It returns true for exactly one caller: a step that is already running, final,
// or claimed within lease is refused. Two parents that finish at the same moment
// both find their shared dependent ready, and this is what makes only one of
// them start it. The claim is the step's started_at, so it clears itself when
// the lease passes if the starter died before the step moved to running.
func (q *Queries) ClaimStepRunStart(ctx context.Context, id string, lease time.Duration) (bool, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ClaimStepRunStart")
	defer span.End()

	tag, err := q.db.Exec(ctx, `
		UPDATE workflow_step_runs
		SET started_at = NOW()
		WHERE id = $1
		  AND status IN ('pending', 'waiting')
		  AND (started_at IS NULL OR started_at < NOW() - make_interval(secs => $2))`, id, lease.Seconds())
	if err != nil {
		return false, fmt.Errorf("claim step run start: %w", err)
	}
	return tag.RowsAffected() == 1, nil
}

// ReleaseStepRunStartClaim gives up a claim taken with ClaimStepRunStart when
// the step could not be started, so the next attempt is not held off by the lease.
func (q *Queries) ReleaseStepRunStartClaim(ctx context.Context, id string) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ReleaseStepRunStartClaim")
	defer span.End()

	if _, err := q.db.Exec(ctx, `
		UPDATE workflow_step_runs
		SET started_at = NULL
		WHERE id = $1 AND status IN ('pending', 'waiting')`, id); err != nil {
		return fmt.Errorf("release step run start claim: %w", err)
	}
	return nil
}

// StepRunNotStarted reports whether a step run is still waiting to be started,
// which is true while another caller holds the start claim and has not yet moved
// the step to running.
func (q *Queries) StepRunNotStarted(ctx context.Context, id string) (bool, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.StepRunNotStarted")
	defer span.End()

	var notStarted bool
	err := q.db.QueryRow(ctx, `SELECT status IN ('pending', 'waiting') FROM workflow_step_runs WHERE id = $1`, id).Scan(&notStarted)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return false, nil
		}
		return false, fmt.Errorf("step run not started: %w", err)
	}
	return notStarted, nil
}
