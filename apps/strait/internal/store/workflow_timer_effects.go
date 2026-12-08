package store

import (
	"context"
	"fmt"

	"strait/internal/domain"

	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel"
)

// The statements below are the effects of fired timers. Each one changes only a
// subject that is still waiting, so applying it again does nothing.

const eventTriggerReturning = `id, event_key, project_id, environment_id, source_type,
	workflow_run_id, workflow_step_run_id, job_run_id,
	status, request_payload, response_payload,
	timeout_secs, requested_at, received_at, expires_at, error,
	notify_url, notify_status, trigger_type, sent_by, filter_expr`

// FinishSleeps ends the sleeps of the given triggers: the trigger is received and
// its step completed with the same output. It returns the triggers it ended.
func (q *Queries) FinishSleeps(ctx context.Context, triggerIDs []string) ([]domain.EventTrigger, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.FinishSleeps")
	defer span.End()

	return q.settleWaits(ctx, "finish sleeps", `
		WITH fired AS (
			UPDATE event_triggers SET status = 'received', received_at = now(), updated_at = now(),
				response_payload = jsonb_build_object(
					'slept_for_secs', round(extract(epoch FROM now() - requested_at)::numeric, 1),
					'completed_at', to_char(now() AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS"Z"'))
			WHERE id = ANY($1) AND status = 'waiting'
			RETURNING *
		),
		steps AS (
			UPDATE workflow_step_runs s SET status = 'completed', finished_at = now(), output = f.response_payload
			FROM fired f
			WHERE s.id = f.workflow_step_run_id AND s.status NOT IN ('completed', 'failed', 'skipped', 'canceled')
		)
		SELECT `+eventTriggerReturning+` FROM fired`, triggerIDs)
}

// TimeOutEventWaits times out the given event triggers that still wait, and fails
// the pipeline steps behind them. It returns the triggers it timed out.
//
// The trigger that shadows a pending approval is left to the approval: the approval row says
// whether it expires. One with a timeout comes due at the same instant and TimeOutApprovals
// decides; one without waits until a person decides, however old the trigger is.
func (q *Queries) TimeOutEventWaits(ctx context.Context, triggerIDs []string) ([]domain.EventTrigger, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.TimeOutEventWaits")
	defer span.End()

	return q.settleWaits(ctx, "time out event waits", `
		WITH fired AS (
			UPDATE event_triggers t SET status = 'timed_out', error = 'event trigger timed out', updated_at = now()
			WHERE t.id = ANY($1) AND t.status = 'waiting'
			  AND NOT (t.id LIKE 'evt:approval:%' AND EXISTS (
				SELECT 1 FROM workflow_step_approvals a
				WHERE a.workflow_step_run_id = t.workflow_step_run_id
				  AND a.status = 'pending'))
			RETURNING *
		),
		steps AS (
			UPDATE workflow_step_runs s SET status = 'failed', finished_at = now(), error = 'event trigger timed out'
			FROM fired f
			WHERE s.id = f.workflow_step_run_id AND f.source_type = 'workflow_step'
			  AND s.status NOT IN ('completed', 'failed', 'skipped', 'canceled')
		)
		SELECT `+eventTriggerReturning+` FROM fired`, triggerIDs)
}

func (q *Queries) settleWaits(ctx context.Context, op, query string, ids []string) ([]domain.EventTrigger, error) {
	rows, err := q.db.Query(ctx, query, ids)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", op, err)
	}
	triggers, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (domain.EventTrigger, error) {
		trigger, scanErr := scanEventTrigger(row)
		if scanErr != nil {
			return domain.EventTrigger{}, scanErr
		}
		return *trigger, nil
	})
	if err != nil {
		return nil, fmt.Errorf("%s: %w", op, err)
	}
	return triggers, nil
}

// TimeOutApprovals times out the given approvals that are still pending, fails
// their steps and closes the event triggers that shadow them. It returns the
// approvals it timed out.
func (q *Queries) TimeOutApprovals(ctx context.Context, approvalIDs []string) ([]domain.WorkflowStepApproval, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.TimeOutApprovals")
	defer span.End()

	rows, err := q.db.Query(ctx, `
		WITH fired AS (
			UPDATE workflow_step_approvals SET status = 'timed_out', error = 'approval timed out'
			WHERE id = ANY($1) AND status = 'pending'
			RETURNING *
		),
		steps AS (
			UPDATE workflow_step_runs s SET status = 'failed', finished_at = now(), error = 'approval timed out'
			FROM fired f
			WHERE s.id = f.workflow_step_run_id AND s.status NOT IN ('completed', 'failed', 'skipped', 'canceled')
		),
		triggers AS (
			UPDATE event_triggers t SET status = 'timed_out', error = 'approval timed out', updated_at = now()
			FROM fired f
			WHERE t.id = 'evt:approval:' || f.workflow_step_run_id::text AND t.status = 'waiting'
		)
		SELECT id, workflow_run_id, workflow_step_run_id, approvers, status,
		       approved_by, requested_at, approved_at, expires_at, error
		FROM fired`, approvalIDs)
	if err != nil {
		return nil, fmt.Errorf("time out approvals: %w", err)
	}
	approvals, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (domain.WorkflowStepApproval, error) {
		approval, scanErr := scanWorkflowStepApproval(row)
		if scanErr != nil {
			return domain.WorkflowStepApproval{}, scanErr
		}
		return *approval, nil
	})
	if err != nil {
		return nil, fmt.Errorf("time out approvals: %w", err)
	}
	return approvals, nil
}
