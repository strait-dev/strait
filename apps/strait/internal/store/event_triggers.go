package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"strait/internal/dbscan"
	"strait/internal/domain"

	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel"
)

// CreateEventTrigger inserts a new event trigger row.
func (q *Queries) CreateEventTrigger(ctx context.Context, trigger *domain.EventTrigger) error {
	q = q.forRecord(ctx, trigger.ProjectID)
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CreateEventTrigger")
	defer span.End()

	// A waiting trigger gets its timer in the same statement: a sleep ends when it
	// is due, and every other wait times out.
	query := `
		WITH created AS (
			INSERT INTO event_triggers (
				id, event_key, project_id, environment_id, source_type,
				workflow_run_id, workflow_step_run_id, job_run_id,
				status, request_payload, response_payload,
				timeout_secs, requested_at, received_at, expires_at, error,
				notify_url, notify_status, trigger_type, sent_by, filter_expr
			)
			VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20, $21)
			ON CONFLICT DO NOTHING
			RETURNING id, project_id, trigger_type, status, expires_at
		),
		timer AS (` + timerInsert(`SELECT CASE WHEN trigger_type = 'sleep' THEN 'sleep' ELSE 'event_timeout' END, id, project_id, expires_at
			FROM created WHERE status = 'waiting'`) + `)
		SELECT 1 FROM created`

	tag, err := q.db.Exec(
		ctx,
		query,
		trigger.ID,
		trigger.EventKey,
		trigger.ProjectID,
		dbscan.NilIfEmptyString(trigger.EnvironmentID),
		trigger.SourceType,
		dbscan.NilIfEmptyString(trigger.WorkflowRunID),
		dbscan.NilIfEmptyString(trigger.WorkflowStepRunID),
		dbscan.NilIfEmptyString(trigger.JobRunID),
		trigger.Status,
		dbscan.NilIfEmptyRawMessage(trigger.RequestPayload),
		dbscan.NilIfEmptyRawMessage(trigger.ResponsePayload),
		trigger.TimeoutSecs,
		trigger.RequestedAt,
		trigger.ReceivedAt,
		trigger.ExpiresAt,
		dbscan.NilIfEmptyString(trigger.Error),
		dbscan.NilIfEmptyString(trigger.NotifyURL),
		defaultIfEmpty(trigger.NotifyStatus, ""),
		defaultIfEmpty(trigger.TriggerType, "event"),
		defaultIfEmpty(trigger.SentBy, ""),
		dbscan.NilIfEmptyRawMessage(trigger.FilterExpr),
	)
	if err != nil {
		return fmt.Errorf("create event trigger: %w", err)
	}
	// A taken event key skips the insert instead of raising a unique violation,
	// which would abort the request transaction the API commits after the 409.
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("event key already exists in project: %w", ErrEventKeyConflict)
	}

	return nil
}

// GetEventTriggerByEventKey retrieves an event trigger by event key without a
// project predicate. Event keys are unique per project, not globally (migration
// 000284 replaced the global UNIQUE(event_key) with UNIQUE(project_id,
// event_key)), so when two projects share a key this returns an arbitrary
// matching row. Use it only for the projectless internal-caller path; callers
// that have a project context must use GetEventTriggerByEventKeyForProject.
func (q *Queries) GetEventTriggerByEventKey(ctx context.Context, eventKey string) (*domain.EventTrigger, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetEventTriggerByEventKey")
	defer span.End()

	query := `
		SELECT id, event_key, project_id, environment_id, source_type,
		       workflow_run_id, workflow_step_run_id, job_run_id,
		       status, request_payload, response_payload,
		       timeout_secs, requested_at, received_at, expires_at, error,
		       notify_url, notify_status, trigger_type, sent_by, filter_expr
		FROM event_triggers
		WHERE event_key = $1`

	trigger, err := scanEventTrigger(q.db.QueryRow(ctx, query, eventKey))
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, nil
		}
		return nil, fmt.Errorf("get event trigger by event key: %w", err)
	}

	return trigger, nil
}

// GetEventTriggerByEventKeyScoped is GetEventTriggerByEventKeyForProject for the project of the scope.
func (q *Queries) GetEventTriggerByEventKeyScoped(ctx context.Context, scope ProjectScope, eventKey string) (*domain.EventTrigger, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetEventTriggerByEventKeyScoped")
	defer span.End()

	projectID, _, err := bindScope(ctx, scope)
	if err != nil {
		return nil, fmt.Errorf("get event trigger by event key: %w", err)
	}
	return q.GetEventTriggerByEventKeyForProject(ctx, eventKey, projectID)
}

// GetEventTriggerByEventKeyForProject retrieves an event trigger by event key
// only when it belongs to the supplied project.
func (q *Queries) GetEventTriggerByEventKeyForProject(ctx context.Context, eventKey, projectID string) (*domain.EventTrigger, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetEventTriggerByEventKeyForProject")
	defer span.End()

	query := `
		SELECT id, event_key, project_id, environment_id, source_type,
		       workflow_run_id, workflow_step_run_id, job_run_id,
		       status, request_payload, response_payload,
		       timeout_secs, requested_at, received_at, expires_at, error,
		       notify_url, notify_status, trigger_type, sent_by, filter_expr
		FROM event_triggers
		WHERE event_key = $1 AND project_id = $2`

	trigger, err := scanEventTrigger(q.db.QueryRow(ctx, query, eventKey, projectID))
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, nil
		}
		return nil, fmt.Errorf("get event trigger by event key for project: %w", err)
	}

	return trigger, nil
}

// GetEventTriggerByStepRunID retrieves an event trigger by its workflow step run ID.
func (q *Queries) GetEventTriggerByStepRunID(ctx context.Context, stepRunID string) (*domain.EventTrigger, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetEventTriggerByStepRunID")
	defer span.End()

	return q.getEventTriggerByStepRunID(ctx, stepRunID, "")
}

// GetEventTriggerByStepRunIDScoped is GetEventTriggerByStepRunID for a trigger of the project.
func (q *Queries) GetEventTriggerByStepRunIDScoped(ctx context.Context, scope ProjectScope, stepRunID string) (*domain.EventTrigger, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetEventTriggerByStepRunIDScoped")
	defer span.End()

	projectID, _, err := bindScope(ctx, scope)
	if err != nil {
		return nil, fmt.Errorf("get event trigger by step run id: %w", err)
	}
	return q.getEventTriggerByStepRunID(ctx, stepRunID, projectID)
}

// getEventTriggerByStepRunID reads the trigger of a step run. A projectID holds it to that project.
func (q *Queries) getEventTriggerByStepRunID(ctx context.Context, stepRunID, projectID string) (*domain.EventTrigger, error) {
	args := sqlArgs{stepRunID}
	query := `
		SELECT id, event_key, project_id, environment_id, source_type,
		       workflow_run_id, workflow_step_run_id, job_run_id,
		       status, request_payload, response_payload,
		       timeout_secs, requested_at, received_at, expires_at, error,
		       notify_url, notify_status, trigger_type, sent_by, filter_expr
		FROM event_triggers
		WHERE workflow_step_run_id = $1`
	if projectID != "" {
		project := args.add(projectID)
		query += " AND project_id = " + project + " AND " + liveProject(project)
	}

	trigger, err := scanEventTrigger(q.db.QueryRow(ctx, query, args...))
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, nil
		}
		return nil, fmt.Errorf("get event trigger by step run id: %w", err)
	}

	return trigger, nil
}

// GetEventTriggerByJobRunID retrieves an event trigger by its job run ID.
func (q *Queries) GetEventTriggerByJobRunID(ctx context.Context, jobRunID string) (*domain.EventTrigger, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetEventTriggerByJobRunID")
	defer span.End()

	query := `
		SELECT id, event_key, project_id, environment_id, source_type,
		       workflow_run_id, workflow_step_run_id, job_run_id,
		       status, request_payload, response_payload,
		       timeout_secs, requested_at, received_at, expires_at, error,
		       notify_url, notify_status, trigger_type, sent_by, filter_expr
		FROM event_triggers
		WHERE job_run_id = $1`

	trigger, err := scanEventTrigger(q.db.QueryRow(ctx, query, jobRunID))
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, nil
		}
		return nil, fmt.Errorf("get event trigger by job run id: %w", err)
	}

	return trigger, nil
}

// UpdateEventTriggerStatus updates the status and related fields of an event trigger.
func (q *Queries) UpdateEventTriggerStatus(
	ctx context.Context,
	id string,
	status string,
	responsePayload json.RawMessage,
	receivedAt *time.Time,
	errMsg string,
) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.UpdateEventTriggerStatus")
	defer span.End()

	query := `
		UPDATE event_triggers
		SET status = $1,
		    response_payload = $2,
		    received_at = $3,
		    error = $4
		WHERE id = $5`

	tag, err := q.db.Exec(
		ctx,
		query,
		status,
		dbscan.NilIfEmptyRawMessage(responsePayload),
		receivedAt,
		dbscan.NilIfEmptyString(errMsg),
		id,
	)
	if err != nil {
		return fmt.Errorf("update event trigger status: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("%w: %s", ErrEventTriggerNotFound, id)
	}

	return nil
}

// eventTriggerInScope is the SQL condition that an event trigger belongs to the live project bound
// to parameter project and, when the next parameter is not empty, to that environment.
func eventTriggerInScope(project int) string {
	p, env := "$"+strconv.Itoa(project), "$"+strconv.Itoa(project+1)+"::text"
	return "project_id = " + p + " AND (" + env + " = '' OR environment_id = NULLIF(" + env + ", '')::uuid) AND " + liveProject(p)
}

// UpdateEventTriggerStatusFrom updates an event trigger only when its current
// status still matches from. This protects API send/cancel paths from stale
// read-then-update races.
func (q *Queries) UpdateEventTriggerStatusFrom(
	ctx context.Context,
	id string,
	from string,
	status string,
	responsePayload json.RawMessage,
	receivedAt *time.Time,
	errMsg string,
) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.UpdateEventTriggerStatusFrom")
	defer span.End()

	return q.moveEventTrigger(ctx, nil, id, from, status, responsePayload, receivedAt, errMsg)
}

// UpdateEventTriggerStatusFromScoped is UpdateEventTriggerStatusFrom for a trigger of the scope;
// one outside it is ErrEventTriggerNotFound.
func (q *Queries) UpdateEventTriggerStatusFromScoped(
	ctx context.Context,
	scope TenantScope,
	id string,
	from string,
	status string,
	responsePayload json.RawMessage,
	receivedAt *time.Time,
	errMsg string,
) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.UpdateEventTriggerStatusFromScoped")
	defer span.End()

	q, projectID, environmentID, err := q.forWrite(ctx, scope)
	if err != nil {
		return fmt.Errorf("update event trigger status: %w", err)
	}
	return q.moveEventTrigger(ctx, []any{projectID, environmentID}, id, from, status, responsePayload, receivedAt, errMsg)
}

// moveEventTrigger moves a trigger out of from. tenant is empty, or the project and environment the
// trigger must belong to.
func (q *Queries) moveEventTrigger(
	ctx context.Context,
	tenant []any,
	id string,
	from string,
	status string,
	responsePayload json.RawMessage,
	receivedAt *time.Time,
	errMsg string,
) error {
	query := `
		UPDATE event_triggers
		SET status = $1,
		    response_payload = $2,
		    received_at = $3,
		    error = $4
		WHERE id = $5
		  AND status = $6`
	current := `SELECT status FROM event_triggers WHERE id = $1`
	if len(tenant) > 0 {
		query += " AND " + eventTriggerInScope(7)
		current += " AND " + eventTriggerInScope(2)
	}

	args := append([]any{
		status,
		dbscan.NilIfEmptyRawMessage(responsePayload),
		receivedAt,
		dbscan.NilIfEmptyString(errMsg),
		id,
		from,
	}, tenant...)
	tag, err := q.db.Exec(ctx, query, args...)
	if err != nil {
		return fmt.Errorf("update event trigger status from %s: %w", from, err)
	}
	if tag.RowsAffected() > 0 {
		return nil
	}

	var actual string
	if err := q.db.QueryRow(ctx, current, append([]any{id}, tenant...)...).Scan(&actual); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return fmt.Errorf("%w: %s", ErrEventTriggerNotFound, id)
		}
		return fmt.Errorf("read event trigger status after conflict: %w", err)
	}
	return fmt.Errorf("%w: event trigger %s from %s actual %s", ErrEventTriggerConflict, id, from, actual)
}

// SetEventTriggerSentBy records who resolved an event trigger (audit trail).
func (q *Queries) SetEventTriggerSentBy(ctx context.Context, scope TenantScope, id, sentBy string) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.SetEventTriggerSentBy")
	defer span.End()

	q, projectID, environmentID, err := q.forWrite(ctx, scope)
	if err != nil {
		return fmt.Errorf("set event trigger sent_by: %w", err)
	}
	tag, err := q.db.Exec(ctx, `UPDATE event_triggers SET sent_by = $1 WHERE id = $2 AND `+eventTriggerInScope(3),
		sentBy, id, projectID, environmentID)
	if err != nil {
		return fmt.Errorf("set event trigger sent_by: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("%w: %s", ErrEventTriggerNotFound, id)
	}
	return nil
}

// ListEventTriggersByProjectScoped returns the event triggers of the project, optionally filtered by
// status, workflow run ID, and/or source type. A scope of one environment lists the triggers of that
// environment only, and a soft-deleted project lists none.
func (q *Queries) ListEventTriggersByProjectScoped(ctx context.Context, scope TenantScope, status, workflowRunID, sourceType string, limit int, cursor *domain.PageCursor) ([]domain.EventTrigger, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListEventTriggersByProjectScoped")
	defer span.End()

	projectID, environmentID, err := bindScope(ctx, scope)
	if err != nil {
		return nil, fmt.Errorf("list event triggers by project: %w", err)
	}

	query := `
		SELECT id, event_key, project_id, environment_id, source_type,
		       workflow_run_id, workflow_step_run_id, job_run_id,
		       status, request_payload, response_payload,
		       timeout_secs, requested_at, received_at, expires_at, error,
		       notify_url, notify_status, trigger_type, sent_by, filter_expr
		FROM event_triggers
		WHERE project_id = $1 AND ` + liveProject("$1")

	args := sqlArgs{projectID}

	if environmentID != "" {
		query += " AND environment_id = " + args.add(environmentID)
	}

	if status != "" {
		query += " AND status = " + args.add(status)
	}

	if workflowRunID != "" {
		query += " AND workflow_run_id = " + args.add(workflowRunID)
	}

	if sourceType != "" {
		query += " AND source_type = " + args.add(sourceType)
	}

	query += keysetAfter(&args, cursor, "requested_at", "id", newestFirst)
	query += keysetOrder("requested_at", "id", newestFirst) + " LIMIT " + args.add(limit)

	rows, err := q.db.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list event triggers by project: %w", err)
	}
	defer rows.Close()

	triggers := make([]domain.EventTrigger, 0, limit)
	for rows.Next() {
		trigger, scanErr := scanEventTrigger(rows)
		if scanErr != nil {
			return nil, fmt.Errorf("scan event trigger: %w", scanErr)
		}
		triggers = append(triggers, *trigger)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list event triggers by project rows: %w", err)
	}

	return triggers, nil
}

// escapeLikePattern escapes LIKE wildcards (%, _, \) in a user-supplied string
// to prevent SQL LIKE pattern injection.
func escapeLikePattern(s string) string {
	s = strings.ReplaceAll(s, `\`, `\\`)
	s = strings.ReplaceAll(s, `%`, `\%`)
	s = strings.ReplaceAll(s, `_`, `\_`)
	return s
}

// ListEventTriggersByKeyPrefixScoped returns the waiting triggers of the project whose event_key
// starts with the given prefix. Uses the text_pattern_ops index for efficient prefix matching.
func (q *Queries) ListEventTriggersByKeyPrefixScoped(ctx context.Context, scope ProjectScope, prefix string) ([]domain.EventTrigger, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListEventTriggersByKeyPrefixScoped")
	defer span.End()

	projectID, _, err := bindScope(ctx, scope)
	if err != nil {
		return nil, fmt.Errorf("list event triggers by key prefix: %w", err)
	}
	escapedPrefix := escapeLikePattern(prefix) + "%"

	query := `
		SELECT id, event_key, project_id, environment_id, source_type,
		       workflow_run_id, workflow_step_run_id, job_run_id,
		       status, request_payload, response_payload,
		       timeout_secs, requested_at, received_at, expires_at, error,
		       notify_url, notify_status, trigger_type, sent_by, filter_expr
		FROM event_triggers
		WHERE event_key LIKE $1 ESCAPE '\'
		  AND status = 'waiting'
		  AND project_id = $2 AND ` + liveProject("$2") + `
		ORDER BY requested_at ASC
		LIMIT 1000`
	args := []any{escapedPrefix, projectID}

	rows, err := q.db.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list event triggers by key prefix: %w", err)
	}
	defer rows.Close()

	triggers := make([]domain.EventTrigger, 0, 1000)
	for rows.Next() {
		trigger, scanErr := scanEventTrigger(rows)
		if scanErr != nil {
			return nil, fmt.Errorf("scan event trigger by key prefix: %w", scanErr)
		}
		triggers = append(triggers, *trigger)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list event triggers by key prefix rows: %w", err)
	}

	return triggers, nil
}

// ListReceivedEventTriggersWithStaleSteps returns triggers that are marked 'received' but whose
// associated step run or job run is still in a non-terminal 'waiting' state. This indicates
// a crash between the trigger update and step/run completion (reconciliation target).
//
// A job run counts only while it is still on the start that opened the wait. A later start that is
// waiting, or a snoozed run, which has no start, waits on something else.
func (q *Queries) ListReceivedEventTriggersWithStaleSteps(ctx context.Context) ([]domain.EventTrigger, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListReceivedEventTriggersWithStaleSteps")
	defer span.End()

	query := `
		(SELECT et.id, et.event_key, et.project_id, et.environment_id, et.source_type,
		       et.workflow_run_id, et.workflow_step_run_id, et.job_run_id,
		       et.status, et.request_payload, et.response_payload,
		       et.timeout_secs, et.requested_at, et.received_at, et.expires_at, et.error,
		       et.notify_url, et.notify_status, et.trigger_type, et.sent_by, et.filter_expr
		FROM event_triggers et
		JOIN workflow_step_runs wsr ON wsr.id = et.workflow_step_run_id
		WHERE et.status = 'received'
		  AND et.source_type = 'workflow_step'
		  AND wsr.status = 'waiting'
		  AND et.received_at < NOW() - INTERVAL '30 seconds'
		LIMIT 1000)

		UNION ALL

		(SELECT et.id, et.event_key, et.project_id, et.environment_id, et.source_type,
		       et.workflow_run_id, et.workflow_step_run_id, et.job_run_id,
		       et.status, et.request_payload, et.response_payload,
		       et.timeout_secs, et.requested_at, et.received_at, et.expires_at, et.error,
		       et.notify_url, et.notify_status, et.trigger_type, et.sent_by, et.filter_expr
		FROM event_triggers et
		JOIN runs r ON r.id = et.job_run_id
		WHERE et.status = 'received'
		  AND et.source_type = 'job_run'
		  AND r.state = 'waiting'
		  AND et.created_at >= r.started_at
		  AND et.received_at < NOW() - INTERVAL '30 seconds'
		LIMIT 1000)
	`

	rows, err := q.db.Query(ctx, query)
	if err != nil {
		return nil, fmt.Errorf("list received event triggers with stale steps: %w", err)
	}
	defer rows.Close()

	triggers := make([]domain.EventTrigger, 0, 4)
	for rows.Next() {
		trigger, scanErr := scanEventTrigger(rows)
		if scanErr != nil {
			return nil, fmt.Errorf("scan stale event trigger: %w", scanErr)
		}
		triggers = append(triggers, *trigger)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list received event triggers with stale steps rows: %w", err)
	}

	return triggers, nil
}

// CancelEventTriggersByWorkflowRunScoped is CancelEventTriggersByWorkflowRun for the triggers of
// the scope.
func (q *Queries) CancelEventTriggersByWorkflowRunScoped(ctx context.Context, scope TenantScope, workflowRunID string) (int64, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CancelEventTriggersByWorkflowRunScoped")
	defer span.End()

	q, projectID, environmentID, err := q.forWrite(ctx, scope)
	if err != nil {
		return 0, fmt.Errorf("cancel event triggers for workflow run: %w", err)
	}
	tag, err := q.db.Exec(ctx, `
		UPDATE event_triggers
		SET status = 'canceled', error = 'workflow canceled'
		WHERE workflow_run_id = $1
		  AND status = 'waiting' AND `+eventTriggerInScope(2), workflowRunID, projectID, environmentID)
	if err != nil {
		return 0, fmt.Errorf("cancel event triggers for workflow run: %w", err)
	}
	return tag.RowsAffected(), nil
}

// CancelEventTriggersByWorkflowRun cancels all waiting event triggers for a given workflow run.
func (q *Queries) CancelEventTriggersByWorkflowRun(ctx context.Context, workflowRunID string) (int64, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CancelEventTriggersByWorkflowRun")
	defer span.End()

	query := `
		UPDATE event_triggers
		SET status = 'canceled', error = 'workflow canceled'
		WHERE workflow_run_id = $1
		  AND status = 'waiting'`

	tag, err := q.db.Exec(ctx, query, workflowRunID)
	if err != nil {
		return 0, fmt.Errorf("cancel event triggers for workflow run: %w", err)
	}

	return tag.RowsAffected(), nil
}

// CancelEventTriggerByJobRun cancels any waiting event trigger for a given job run.
func (q *Queries) CancelEventTriggerByJobRun(ctx context.Context, jobRunID string) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CancelEventTriggerByJobRun")
	defer span.End()

	query := `
		UPDATE event_triggers
		SET status = 'canceled', error = 'job run canceled'
		WHERE job_run_id = $1
		  AND status = 'waiting'`

	if _, err := q.db.Exec(ctx, query, jobRunID); err != nil {
		return fmt.Errorf("cancel event trigger for job run: %w", err)
	}

	return nil
}

// UpdateEventTriggerNotifyStatus updates only the notify_status field of an event trigger.
func (q *Queries) UpdateEventTriggerNotifyStatus(ctx context.Context, id string, notifyStatus string) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.UpdateEventTriggerNotifyStatus")
	defer span.End()

	query := `UPDATE event_triggers SET notify_status = $1 WHERE id = $2`
	tag, err := q.db.Exec(ctx, query, notifyStatus, id)
	if err != nil {
		return fmt.Errorf("update event trigger notify status: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("%w: %s", ErrEventTriggerNotFound, id)
	}
	return nil
}

// DeleteEventTriggersFinishedBefore deletes terminal event triggers older than the given time.
func (q *Queries) CountEventTriggersFinishedBefore(ctx context.Context, before time.Time) (int64, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CountEventTriggersFinishedBefore")
	defer span.End()

	query := `
		SELECT COUNT(*) FROM event_triggers
		WHERE status IN ('received', 'timed_out', 'canceled')
		  AND COALESCE(received_at, expires_at) < $1`

	var count int64
	if err := q.db.QueryRow(ctx, query, before).Scan(&count); err != nil {
		return 0, fmt.Errorf("count old event triggers: %w", err)
	}
	return count, nil
}

func (q *Queries) DeleteEventTriggersFinishedBefore(ctx context.Context, before time.Time, limit int) (int64, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.DeleteEventTriggersFinishedBefore")
	defer span.End()

	query := `
		DELETE FROM event_triggers
		WHERE id IN (
			SELECT id FROM event_triggers
			WHERE status IN ('received', 'timed_out', 'canceled')
			  AND COALESCE(received_at, expires_at) < $1
			LIMIT $2
		)`

	tag, err := q.db.Exec(ctx, query, before, limit)
	if err != nil {
		return 0, fmt.Errorf("delete old event triggers: %w", err)
	}

	return tag.RowsAffected(), nil
}

func (q *Queries) CountEventTriggersFinishedBeforeForProject(ctx context.Context, scope TenantScope, before time.Time) (int64, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CountEventTriggersFinishedBeforeForProject")
	defer span.End()

	projectID, environmentID, err := bindScope(ctx, scope)
	if err != nil {
		return 0, fmt.Errorf("count old project event triggers: %w", err)
	}

	query := `
		SELECT COUNT(*) FROM event_triggers
		WHERE project_id = $1
		  AND ($2::text = '' OR environment_id = NULLIF($2::text, '')::uuid)
		  AND ` + liveProject("$1") + `
		  AND status IN ('received', 'timed_out', 'canceled')
		  AND COALESCE(received_at, expires_at) < $3`

	var count int64
	if err := q.db.QueryRow(ctx, query, projectID, environmentID, before).Scan(&count); err != nil {
		return 0, fmt.Errorf("count old project event triggers: %w", err)
	}
	return count, nil
}

func (q *Queries) DeleteEventTriggersFinishedBeforeForProject(ctx context.Context, scope TenantScope, before time.Time, limit int) (int64, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.DeleteEventTriggersFinishedBeforeForProject")
	defer span.End()

	q, projectID, environmentID, err := q.forWrite(ctx, scope)
	if err != nil {
		return 0, fmt.Errorf("delete old project event triggers: %w", err)
	}

	query := `
		DELETE FROM event_triggers
		WHERE id IN (
			SELECT id FROM event_triggers
			WHERE project_id = $1
			  AND ($2::text = '' OR environment_id = NULLIF($2::text, '')::uuid)
			  AND ` + liveProject("$1") + `
			  AND status IN ('received', 'timed_out', 'canceled')
			  AND COALESCE(received_at, expires_at) < $3
			LIMIT $4
		)`

	tag, err := q.db.Exec(ctx, query, projectID, environmentID, before, limit)
	if err != nil {
		return 0, fmt.Errorf("delete old project event triggers: %w", err)
	}

	return tag.RowsAffected(), nil
}

func scanEventTrigger(scanner scanTarget) (*domain.EventTrigger, error) {
	var trigger domain.EventTrigger
	var environmentID *string
	var workflowRunID *string
	var workflowStepRunID *string
	var jobRunID *string
	var requestPayload []byte
	var responsePayload []byte
	var errText *string
	var notifyURL *string
	var notifyStatus *string
	var triggerType *string
	var sentBy *string
	var filterExpr []byte

	err := scanner.Scan(
		&trigger.ID,
		&trigger.EventKey,
		&trigger.ProjectID,
		&environmentID,
		&trigger.SourceType,
		&workflowRunID,
		&workflowStepRunID,
		&jobRunID,
		&trigger.Status,
		&requestPayload,
		&responsePayload,
		&trigger.TimeoutSecs,
		&trigger.RequestedAt,
		&trigger.ReceivedAt,
		&trigger.ExpiresAt,
		&errText,
		&notifyURL,
		&notifyStatus,
		&triggerType,
		&sentBy,
		&filterExpr,
	)
	if err != nil {
		return nil, err
	}

	if environmentID != nil {
		trigger.EnvironmentID = *environmentID
	}
	if workflowRunID != nil {
		trigger.WorkflowRunID = *workflowRunID
	}
	if workflowStepRunID != nil {
		trigger.WorkflowStepRunID = *workflowStepRunID
	}
	if jobRunID != nil {
		trigger.JobRunID = *jobRunID
	}
	if requestPayload != nil {
		trigger.RequestPayload = json.RawMessage(requestPayload)
	}
	if responsePayload != nil {
		trigger.ResponsePayload = json.RawMessage(responsePayload)
	}
	if errText != nil {
		trigger.Error = *errText
	}
	if notifyURL != nil {
		trigger.NotifyURL = *notifyURL
	}
	if notifyStatus != nil {
		trigger.NotifyStatus = *notifyStatus
	}
	if triggerType != nil {
		trigger.TriggerType = *triggerType
	}
	if sentBy != nil {
		trigger.SentBy = *sentBy
	}
	if filterExpr != nil {
		trigger.FilterExpr = json.RawMessage(filterExpr)
	}

	return &trigger, nil
}

// ReceiveEventAndRequeueRun atomically marks a trigger as received and
// re-queues the associated job run (waiting → queued) with checkpoint data.
// This prevents a crash between the two steps from leaving the system
// inconsistent. Only applicable to job_run source type triggers.
func (q *Queries) ReceiveEventAndRequeueRun(ctx context.Context, scope TenantScope, triggerID string, payload json.RawMessage, receivedAt time.Time, jobRunID string) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ReceiveEventAndRequeueRun")
	defer span.End()

	_, ok := q.db.(TxBeginner)
	if !ok {
		// Non-atomic fallback is unsafe: marking the trigger as received and
		// requeuing the run must happen atomically. Return an error instead
		// of executing two separate operations that could leave the system
		// in an inconsistent state if the second one fails.
		return fmt.Errorf("receive event and requeue run requires transaction support: %w", ErrTransactionUnsupported)
	}

	// The run is held to the trigger's project: the trigger carries the caller's
	// environment, and the run it resumes is the one it names.
	project, err := NewProjectScope(scope.ProjectID())
	if err != nil {
		return fmt.Errorf("receive event: %w", err)
	}
	within, err := bindRunTenant(ctx, project)
	if err != nil {
		return fmt.Errorf("receive event: %w", err)
	}
	q, _, _, err = q.forWrite(ctx, scope)
	if err != nil {
		return fmt.Errorf("receive event: %w", err)
	}

	return q.withTx(ctx, func(txQ *Queries) error {
		state, found, err := txQ.lockRun(ctx, jobRunID)
		if err != nil {
			return err
		}
		if err := txQ.UpdateEventTriggerStatusFromScoped(ctx, scope, triggerID, domain.EventTriggerStatusWaiting, domain.EventTriggerStatusReceived, payload, &receivedAt, ""); err != nil {
			return fmt.Errorf("update trigger status: %w", err)
		}
		if found && state != domain.RunStateWaiting {
			return &RunNotWaitingError{State: state}
		}
		return txQ.requeueWaitingRun(ctx, jobRunID, payload, within)
	})
}

// RunNotWaitingError reports an event sent to a run that has left its wait. It unwraps to
// ErrRunConflict.
type RunNotWaitingError struct {
	State domain.RunStateName
}

func (e *RunNotWaitingError) Error() string {
	return fmt.Sprintf("run is %s, not waiting", e.State)
}

func (e *RunNotWaitingError) Unwrap() error { return ErrRunConflict }

// ReceiveEventAndCompleteStep marks the event wait of a workflow step received and completes the
// step with the payload, in one transaction under the workflow run's row lock, which the paths that
// advance a workflow take before they write its steps and waits. It writes nothing and returns
// ErrEventTriggerConflict when the wait has closed, ErrStepNotWaiting when the step or its workflow
// run has finished, or ErrStepAwaitsApproval for a step an approval has not let through: approving
// takes a permission and an identity that sending an event does not.
func (q *Queries) ReceiveEventAndCompleteStep(ctx context.Context, scope TenantScope, triggerID string, payload json.RawMessage, receivedAt time.Time, stepRunID string) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ReceiveEventAndCompleteStep")
	defer span.End()

	q, projectID, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return fmt.Errorf("receive event: %w", err)
	}
	if _, ok := q.db.(TxBeginner); !ok {
		return fmt.Errorf("receive event and complete step requires transaction support: %w", ErrTransactionUnsupported)
	}
	return q.withTx(ctx, func(txQ *Queries) error {
		var workflow domain.WorkflowRunStatus
		var gated bool
		err := txQ.db.QueryRow(ctx, `
			SELECT w.status, EXISTS (
				SELECT 1 FROM workflow_step_approvals a WHERE a.workflow_step_run_id = $1 AND a.status <> 'approved')
			FROM workflow_runs w
			WHERE w.id = (SELECT workflow_run_id FROM workflow_step_runs WHERE id = $1)
			  AND w.project_id = $2
			FOR NO KEY UPDATE OF w`, stepRunID, projectID).Scan(&workflow, &gated)
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrStepNotWaiting
		}
		if err != nil {
			return fmt.Errorf("lock workflow run: %w", err)
		}
		if gated {
			return ErrStepAwaitsApproval
		}
		if err := txQ.UpdateEventTriggerStatusFromScoped(ctx, scope, triggerID, domain.EventTriggerStatusWaiting, domain.EventTriggerStatusReceived, payload, &receivedAt, ""); err != nil {
			return fmt.Errorf("update trigger status: %w", err)
		}
		if workflow.IsTerminal() {
			return ErrStepNotWaiting
		}
		completed, err := txQ.db.Exec(ctx, `
			UPDATE workflow_step_runs SET status = 'completed', output = $2, finished_at = $3
			WHERE id = $1 AND status NOT IN ('completed', 'failed', 'skipped', 'canceled')`,
			stepRunID, dbscan.NilIfEmptyRawMessage(payload), receivedAt)
		if err != nil {
			return fmt.Errorf("complete waiting step: %w", err)
		}
		if completed.RowsAffected() == 0 {
			return ErrStepNotWaiting
		}
		return nil
	})
}

// EventStepWait is the event wait of a workflow step: the trigger that holds it and the step run it
// holds.
type EventStepWait struct {
	TriggerID string
	StepRunID string
}

// ReceiveEventsAndCompleteSteps is ReceiveEventAndCompleteStep for many waits at once, in two
// statements however many there are: one locks the workflow runs of the steps in id order, the other
// marks every wait that can still be received and completes the step it holds. The lock comes
// first and the write is a statement of its own, so the write reads what the writers that held the
// locks committed. Two sends over overlapping runs take the locks in the same order and cannot
// deadlock.
//
// A wait that has closed, whose step or workflow run has finished, or whose step an approval has
// not let through is left alone: it is not in the result, and the others are received. The result
// lists the waits it received, in the order of waits. It runs on one transaction, so the caller
// that also advances the steps commits or rolls back both.
func (q *Queries) ReceiveEventsAndCompleteSteps(
	ctx context.Context,
	scope TenantScope,
	waits []EventStepWait,
	payload json.RawMessage,
	receivedAt time.Time,
	sentBy string,
) ([]EventStepWait, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ReceiveEventsAndCompleteSteps")
	defer span.End()

	if len(waits) == 0 {
		return nil, nil
	}
	q, projectID, environmentID, err := q.forWrite(ctx, scope)
	if err != nil {
		return nil, fmt.Errorf("receive events: %w", err)
	}
	if _, ok := q.db.(TxBeginner); !ok {
		return nil, fmt.Errorf("receive events and complete steps requires transaction support: %w", ErrTransactionUnsupported)
	}

	triggerIDs := make([]string, len(waits))
	stepRunIDs := make([]string, len(waits))
	for i, wait := range waits {
		triggerIDs[i], stepRunIDs[i] = wait.TriggerID, wait.StepRunID
	}
	finished := make([]string, 0, 6)
	for _, status := range []domain.WorkflowRunStatus{
		domain.WfStatusCompleted, domain.WfStatusFailed, domain.WfStatusTimedOut, domain.WfStatusCanceled,
		domain.WfStatusCompensated, domain.WfStatusCompensationFailed,
	} {
		finished = append(finished, string(status))
	}

	var received []string
	err = q.withTx(ctx, func(txQ *Queries) error {
		if _, err := txQ.db.Exec(ctx, `
			SELECT w.id FROM workflow_runs w
			WHERE w.project_id = $1
			  AND w.id IN (SELECT s.workflow_run_id FROM workflow_step_runs s WHERE s.id = ANY($2::uuid[]))
			ORDER BY w.id
			FOR NO KEY UPDATE OF w`, projectID, stepRunIDs); err != nil {
			return fmt.Errorf("lock workflow runs: %w", err)
		}

		rows, err := txQ.db.Query(ctx, `
			WITH wanted AS (
				SELECT * FROM unnest($1::text[], $2::uuid[]) AS w(trigger_id, step_run_id)
			), eligible AS (
				SELECT w.trigger_id, w.step_run_id
				FROM wanted w
				JOIN workflow_step_runs s ON s.id = w.step_run_id
				JOIN workflow_runs r ON r.id = s.workflow_run_id AND r.project_id = $3
				WHERE NOT (r.status = ANY($4::text[]))
				  AND s.status NOT IN ('completed', 'failed', 'skipped', 'canceled')
				  AND NOT EXISTS (
					SELECT 1 FROM workflow_step_approvals a
					WHERE a.workflow_step_run_id = s.id AND a.status <> 'approved')
			), received AS (
				UPDATE event_triggers t
				SET status = 'received', response_payload = $5, received_at = $6, error = NULL, sent_by = $7
				FROM eligible e
				WHERE t.id = e.trigger_id AND t.status = 'waiting'
				  AND t.project_id = $3
				  AND ($8::text = '' OR t.environment_id = NULLIF($8::text, '')::uuid)
				  AND `+liveProject("$3")+`
				RETURNING t.id, e.step_run_id
			), completed AS (
				UPDATE workflow_step_runs s
				SET status = 'completed', output = $5, finished_at = $6
				FROM received r
				WHERE s.id = r.step_run_id
				RETURNING s.id
			)
			SELECT id FROM received`,
			triggerIDs, stepRunIDs, projectID, finished, dbscan.NilIfEmptyRawMessage(payload), receivedAt, sentBy, environmentID)
		if err != nil {
			return fmt.Errorf("receive waits and complete steps: %w", err)
		}
		defer rows.Close()
		received = received[:0]
		for rows.Next() {
			var id string
			if err := rows.Scan(&id); err != nil {
				return fmt.Errorf("scan received wait: %w", err)
			}
			received = append(received, id)
		}
		return rows.Err()
	})
	if err != nil {
		return nil, err
	}

	byTrigger := make(map[string]struct{}, len(received))
	for _, id := range received {
		byTrigger[id] = struct{}{}
	}
	out := make([]EventStepWait, 0, len(received))
	for _, wait := range waits {
		if _, ok := byTrigger[wait.TriggerID]; ok {
			out = append(out, wait)
		}
	}
	return out, nil
}

// lockRun locks the row of a run for the rest of the transaction and returns its state. Every
// writer that changes a run and one of its event waits takes this lock before it writes the wait,
// so they cannot deadlock each other and each reads what the one before it committed. It reports
// false when the run, or its live project, does not exist.
func (q *Queries) lockRun(ctx context.Context, runID string) (domain.RunStateName, bool, error) {
	var state domain.RunStateName
	err := q.db.QueryRow(ctx, `
		WITH `+runProjectLock("(SELECT project_id FROM runs WHERE id = $1::uuid)")+`
		SELECT r.state FROM runs r
		WHERE r.id = $1::uuid AND `+runProjectLive+`
		FOR NO KEY UPDATE OF r`, runID).Scan(&state)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", false, nil
	}
	if err != nil {
		return "", false, fmt.Errorf("lock run: %w", err)
	}
	return state, true, nil
}

// ResumeFromReceivedWait queues the run of a received event wait that never resumed it, and
// reports whether it did. What it requires holds under the run's row lock: the wait is received,
// the run still waits, and it is still on the start that opened the wait. The checkpoint holding
// the event payload commits with the move.
func (q *Queries) ResumeFromReceivedWait(ctx context.Context, triggerID, runID string) (bool, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ResumeFromReceivedWait")
	defer span.End()

	if _, ok := q.db.(TxBeginner); !ok {
		return false, fmt.Errorf("resume from received wait requires transaction support: %w", ErrTransactionUnsupported)
	}
	var resumed bool
	err := q.withTx(ctx, func(txQ *Queries) error {
		resumed = false
		state, found, err := txQ.lockRun(ctx, runID)
		if err != nil || !found || state != domain.RunStateWaiting {
			return err
		}
		var payload []byte
		err = txQ.db.QueryRow(ctx, `
			SELECT t.response_payload FROM event_triggers t
			JOIN runs r ON r.id = t.job_run_id
			WHERE t.id = $1 AND r.id = $2::uuid AND t.status = 'received' AND t.created_at >= r.started_at`,
			triggerID, runID).Scan(&payload)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return fmt.Errorf("read received wait: %w", err)
		}
		if err := txQ.requeueWaitingRun(ctx, runID, payload, nil); err != nil {
			return err
		}
		resumed = true
		return nil
	})
	if err != nil {
		return false, err
	}
	return resumed, nil
}

// requeueWaitingRun is the one resume edge from waiting to queued, so it skips the move table and
// keeps the compare-and-set. It runs inside the caller's transaction.
func (q *Queries) requeueWaitingRun(ctx context.Context, runID string, payload json.RawMessage, within *runTenant) error {
	moved, err := q.moveRun(ctx, runID, domain.RunStateWaiting, domain.RunStateQueued, nil, nil, within)
	if err != nil {
		return fmt.Errorf("requeue run: %w", err)
	}
	if !moved {
		if err := q.requireRunInTenant(ctx, runID, within); err != nil {
			return err
		}
		return fmt.Errorf("%w: id %s from %s", ErrRunConflict, runID, domain.RunStateWaiting)
	}
	if len(payload) == 0 {
		return nil
	}
	if err := q.CreateRunCheckpoint(ctx, &domain.RunCheckpoint{RunID: runID, Source: "event_trigger", State: payload}); err != nil {
		return fmt.Errorf("create event checkpoint: %w", err)
	}
	return nil
}

// BatchReceiveEventTriggers atomically marks multiple triggers as received
// within a single transaction. Returns the list of trigger IDs that were
// successfully updated. If the underlying DBTX doesn't support transactions,
// falls back to sequential updates.
func (q *Queries) BatchReceiveEventTriggers(ctx context.Context, scope TenantScope, triggerIDs []string, payload json.RawMessage, receivedAt time.Time, sentBy string) ([]string, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.BatchReceiveEventTriggers")
	defer span.End()

	if len(triggerIDs) == 0 {
		return nil, nil
	}

	q, _, _, bindErr := q.forWrite(ctx, scope)
	if bindErr != nil {
		return nil, fmt.Errorf("receive event triggers: %w", bindErr)
	}

	do := func(txQ *Queries) ([]string, error) {
		var resolved []string
		for _, id := range triggerIDs {
			if err := txQ.UpdateEventTriggerStatusFromScoped(ctx, scope, id, domain.EventTriggerStatusWaiting, domain.EventTriggerStatusReceived, payload, &receivedAt, ""); err != nil {
				if errors.Is(err, ErrEventTriggerConflict) {
					continue
				}
				return resolved, fmt.Errorf("update trigger %s: %w", id, err)
			}
			if sentBy != "" {
				_ = txQ.SetEventTriggerSentBy(ctx, scope, id, sentBy) // non-fatal
			}
			resolved = append(resolved, id)
		}
		return resolved, nil
	}

	_, ok := q.db.(TxBeginner)
	if !ok {
		return do(q)
	}

	var resolved []string
	err := q.withTx(ctx, func(txQ *Queries) error {
		var txErr error
		resolved, txErr = do(txQ)
		return txErr
	})
	return resolved, err
}

func defaultIfEmpty(s, def string) string {
	if s == "" {
		return def
	}
	return s
}

func (q *Queries) CountActiveEventTriggersByProject(ctx context.Context, projectID string) (int, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CountActiveEventTriggersByProject")
	defer span.End()

	var count int
	err := q.db.QueryRow(ctx,
		`SELECT COUNT(*) FROM event_triggers WHERE project_id = $1 AND status = 'waiting'`,
		projectID,
	).Scan(&count)
	if err != nil {
		return 0, fmt.Errorf("count active event triggers: %w", err)
	}
	return count, nil
}
