package store

import (
	"context"
	"errors"
	"fmt"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel"

	"strait/internal/domain"
)

// The waits of the runs of every kind as a caller sees them. Job runs and pipeline runs keep theirs in run_waits, and
// workflow runs keep theirs in workflow_run_waits, where only those for an event are waits of this list.

// workflowEventWaits is the event waits of visible workflow runs in the columns of run_waits. The event that ended one
// is not copied into it: GetStoredEvent has its payload. A wait with no timeout has the zero time for expires_at.
const workflowEventWaits = `(
		SELECT w.id::text AS id, w.event_key, w.project_id, w.environment_id, '` + domain.EventSourceWorkflowRun + `'::text AS source_type,
			NULL::uuid AS pipeline_run_id, NULL::uuid AS pipeline_step_run_id, NULL::uuid AS job_run_id,
			w.state, CASE w.state WHEN 'open' THEN 'waiting' WHEN 'resolved' THEN 'received' WHEN 'expired' THEN 'timed_out' ELSE 'canceled' END AS status,
			NULL::jsonb AS request_payload, NULL::jsonb AS response_payload,
			COALESCE(round(extract(epoch FROM w.due_at - w.opened_at)), 0)::integer AS timeout_secs, w.opened_at AS requested_at,
			CASE WHEN w.state = 'resolved' THEN w.closed_at END AS received_at, COALESCE(w.due_at, '0001-01-01 00:00:00+00') AS expires_at, NULL::text AS error,
			NULL::text AS notify_url, NULL::text AS notify_status, '` + domain.TriggerTypeEvent + `'::text AS trigger_type, NULL::text AS sent_by,
			w.filter AS filter_expr, w.run_id AS workflow_run_id
		FROM workflow_run_waits w
		WHERE w.kind = 'event'
		  AND NOT EXISTS (SELECT 1 FROM runs hidden WHERE hidden.id = w.run_id AND hidden.kind = 'workflow' AND hidden.visible_until <= now())
	) workflow_waits`

// workflowWaitStates are the states of workflow_run_waits under the statuses of run_waits.
var workflowWaitStates = map[string]string{
	domain.EventTriggerStatusWaiting:  "open",
	domain.EventTriggerStatusReceived: "resolved",
	domain.EventTriggerStatusTimedOut: "expired",
	domain.EventTriggerStatusCanceled: "canceled",
}

// RunWaitFilter narrows a list of waits. Empty fields do not. RunID is the run of any kind that waits.
type RunWaitFilter struct {
	Status     string
	EventKey   string
	RunID      string
	SourceType string
	Limit      int
	Cursor     *domain.PageCursor
}

// ofRunWaits is the clause over run_waits. pipelineRunID, when set, holds it to the waits of one pipeline run.
func (f RunWaitFilter) ofRunWaits(args *sqlArgs, environmentID, pipelineRunID string) string {
	clause := " AND " + visibleWait + " AND " + liveProject("$1") + inEnvironment(args, "environment_id", environmentID)
	if f.Status != "" {
		clause += " AND status = " + args.add(f.Status)
	}
	if f.EventKey != "" {
		clause += " AND event_key = " + args.add(f.EventKey)
	}
	if pipelineRunID != "" {
		clause += " AND pipeline_run_id = " + args.add(pipelineRunID)
	}
	if f.RunID != "" {
		run := args.add(f.RunID)
		clause += " AND (pipeline_run_id = " + run + " OR job_run_id = " + run + ")"
	}
	if f.SourceType != "" {
		clause += " AND source_type = " + args.add(f.SourceType)
	}
	return clause
}

// ofWorkflowRuns is the clause over workflowEventWaits.
func (f RunWaitFilter) ofWorkflowRuns(args *sqlArgs, environmentID string) string {
	clause := " AND " + liveProject("$1") + inEnvironment(args, "environment_id", environmentID)
	if f.Status != "" {
		clause += " AND state = " + args.add(workflowWaitStates[f.Status])
	}
	if f.EventKey != "" {
		clause += " AND event_key = " + args.add(f.EventKey)
	}
	if f.RunID != "" {
		clause += " AND workflow_run_id = " + args.add(f.RunID)
	}
	return clause
}

func (f RunWaitFilter) page(args *sqlArgs) string {
	return keysetAfter(args, f.Cursor, "requested_at", "id", newestFirst) +
		keysetOrder("requested_at", "id", newestFirst) + " LIMIT " + args.add(f.Limit)
}

func scanRunWait(row scanTarget) (*domain.EventTrigger, error) {
	var workflowRunID *string
	wait, err := scanEventTrigger(row, &workflowRunID)
	if err != nil {
		return nil, err
	}
	if workflowRunID != nil {
		wait.WorkflowRunID = *workflowRunID
	}
	return wait, nil
}

// GetRunWait returns one wait of a run of the scope, or ErrEventTriggerNotFound. Of a workflow run it knows the waits
// for an event.
func (q *Queries) GetRunWait(ctx context.Context, scope TenantScope, waitID string) (*domain.EventTrigger, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetRunWait")
	defer span.End()

	projectID, environmentID, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("get wait: %w", err)
	}
	args := sqlArgs{projectID, waitID}
	query := `SELECT ` + eventTriggerReturning + `, NULL::uuid FROM run_waits
		WHERE project_id = $1 AND id = $2::text` + RunWaitFilter{}.ofRunWaits(&args, environmentID, "")
	if uuid.Validate(waitID) == nil {
		query += ` UNION ALL SELECT ` + eventTriggerReturning + `, workflow_run_id FROM ` + workflowEventWaits + `
		WHERE project_id = $1 AND id = $2::text` + RunWaitFilter{}.ofWorkflowRuns(&args, environmentID)
	}
	wait, err := scanRunWait(q.db.QueryRow(ctx, query, args...))
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrEventTriggerNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("get wait: %w", err)
	}
	return wait, nil
}

// ListRunWaits returns the waits of the runs of the scope, newest first: those of job runs and pipeline runs, and those
// of workflow runs for an event.
func (q *Queries) ListRunWaits(ctx context.Context, scope TenantScope, filter RunWaitFilter) ([]domain.EventTrigger, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListRunWaits")
	defer span.End()

	projectID, environmentID, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("list waits: %w", err)
	}
	if filter.RunID != "" && uuid.Validate(filter.RunID) != nil {
		return []domain.EventTrigger{}, nil
	}
	args := sqlArgs{projectID}
	page := filter.page(&args)
	// Each table gives its own page, read from its own index.
	rows, err := q.db.Query(ctx, `
		SELECT * FROM (
			(SELECT `+eventTriggerReturning+`, NULL::uuid AS workflow_run_id FROM run_waits WHERE project_id = $1`+
		filter.ofRunWaits(&args, environmentID, "")+page+`)
			UNION ALL
			(SELECT `+eventTriggerReturning+`, workflow_run_id FROM `+workflowEventWaits+` WHERE project_id = $1`+
		filter.ofWorkflowRuns(&args, environmentID)+workflowSource(&args, filter.SourceType)+page+`)
		) waits WHERE true`+page, args...)
	if err != nil {
		return nil, fmt.Errorf("list waits: %w", err)
	}
	return collectEventTriggers(rows, filter.Limit, scanRunWait)
}

func workflowSource(args *sqlArgs, sourceType string) string {
	if sourceType == "" {
		return ""
	}
	return " AND source_type = " + args.add(sourceType)
}

func collectEventTriggers(rows pgx.Rows, limit int, scan func(scanTarget) (*domain.EventTrigger, error)) ([]domain.EventTrigger, error) {
	defer rows.Close()

	triggers := make([]domain.EventTrigger, 0, limit)
	for rows.Next() {
		trigger, err := scan(rows)
		if err != nil {
			return nil, fmt.Errorf("scan event trigger: %w", err)
		}
		triggers = append(triggers, *trigger)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list event triggers by project rows: %w", err)
	}
	return triggers, nil
}
