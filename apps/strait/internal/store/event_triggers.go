package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"strait/internal/crashpoint"
	"strait/internal/dbscan"
	"strait/internal/domain"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"go.opentelemetry.io/otel"
)

// CreateEventTrigger inserts a new event trigger row.
func (q *Queries) CreateEventTrigger(ctx context.Context, trigger *domain.EventTrigger) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CreateEventTrigger")
	defer span.End()

	query := `
		INSERT INTO event_triggers (
			id, event_key, project_id, environment_id, source_type,
			workflow_run_id, workflow_step_run_id, job_run_id,
			status, request_payload, response_payload,
			timeout_secs, requested_at, received_at, expires_at, error,
		       notify_url, notify_status, trigger_type, sent_by
		)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20)`

	if _, err := q.db.Exec(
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
	); err != nil {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == "23505" {
			return fmt.Errorf("event key already exists in project: %w", ErrEventKeyConflict)
		}
		return fmt.Errorf("create event trigger: %w", err)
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
		       notify_url, notify_status, trigger_type, sent_by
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
		       notify_url, notify_status, trigger_type, sent_by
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

	query := `
		SELECT id, event_key, project_id, environment_id, source_type,
		       workflow_run_id, workflow_step_run_id, job_run_id,
		       status, request_payload, response_payload,
		       timeout_secs, requested_at, received_at, expires_at, error,
		       notify_url, notify_status, trigger_type, sent_by
		FROM event_triggers
		WHERE workflow_step_run_id = $1`

	trigger, err := scanEventTrigger(q.db.QueryRow(ctx, query, stepRunID))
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
		       notify_url, notify_status, trigger_type, sent_by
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

// ListExpiredEventTriggers returns all event triggers in waiting status whose expires_at has passed.
func (q *Queries) ListExpiredEventTriggers(ctx context.Context) ([]domain.EventTrigger, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListExpiredEventTriggers")
	defer span.End()

	query := `
		SELECT id, event_key, project_id, environment_id, source_type,
		       workflow_run_id, workflow_step_run_id, job_run_id,
		       status, request_payload, response_payload,
		       timeout_secs, requested_at, received_at, expires_at, error,
		       notify_url, notify_status, trigger_type, sent_by
		FROM event_triggers
		WHERE status = 'waiting' AND expires_at <= NOW()
		ORDER BY expires_at ASC
		LIMIT 1000`

	rows, err := q.db.Query(ctx, query)
	if err != nil {
		return nil, fmt.Errorf("list expired event triggers: %w", err)
	}
	defer rows.Close()

	triggers := make([]domain.EventTrigger, 0, 8)
	for rows.Next() {
		trigger, scanErr := scanEventTrigger(rows)
		if scanErr != nil {
			return nil, fmt.Errorf("scan expired event trigger: %w", scanErr)
		}
		triggers = append(triggers, *trigger)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list expired event triggers rows: %w", err)
	}

	return triggers, nil
}

// ListEventTriggersByProject returns event triggers for a project, optionally filtered by status,
// workflow run ID, and/or source type.
func (q *Queries) ListEventTriggersByProject(ctx context.Context, projectID, environmentID, status, workflowRunID, sourceType string, limit int, cursor *time.Time) ([]domain.EventTrigger, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListEventTriggersByProject")
	defer span.End()

	query := `
		SELECT id, event_key, project_id, environment_id, source_type,
		       workflow_run_id, workflow_step_run_id, job_run_id,
		       status, request_payload, response_payload,
		       timeout_secs, requested_at, received_at, expires_at, error,
		       notify_url, notify_status, trigger_type, sent_by
		FROM event_triggers
		WHERE project_id = $1`

	args := []any{projectID}
	argIdx := 2

	if environmentID != "" {
		query += fmt.Sprintf(" AND environment_id = $%d", argIdx)
		args = append(args, environmentID)
		argIdx++
	}

	if status != "" {
		query += fmt.Sprintf(" AND status = $%d", argIdx)
		args = append(args, status)
		argIdx++
	}

	if workflowRunID != "" {
		query += fmt.Sprintf(" AND workflow_run_id = $%d", argIdx)
		args = append(args, workflowRunID)
		argIdx++
	}

	if sourceType != "" {
		query += fmt.Sprintf(" AND source_type = $%d", argIdx)
		args = append(args, sourceType)
		argIdx++
	}

	if cursor != nil {
		query += fmt.Sprintf(" AND requested_at < $%d", argIdx)
		args = append(args, *cursor)
		argIdx++
	}

	query += " ORDER BY requested_at DESC"
	query += fmt.Sprintf(" LIMIT $%d", argIdx)
	args = append(args, limit)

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

// ListEventTriggersByKeyPrefix returns all waiting triggers whose event_key starts with the given prefix.
// Uses the text_pattern_ops index for efficient prefix matching.
// When projectID is non-empty, results are scoped to that project.
func (q *Queries) ListEventTriggersByKeyPrefix(ctx context.Context, prefix string, projectID string) ([]domain.EventTrigger, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListEventTriggersByKeyPrefix")
	defer span.End()

	escapedPrefix := escapeLikePattern(prefix) + "%"

	var query string
	var args []any

	if projectID != "" {
		query = `
			SELECT id, event_key, project_id, environment_id, source_type,
			       workflow_run_id, workflow_step_run_id, job_run_id,
			       status, request_payload, response_payload,
			       timeout_secs, requested_at, received_at, expires_at, error,
			       notify_url, notify_status, trigger_type, sent_by
			FROM event_triggers
			WHERE event_key LIKE $1 ESCAPE '\'
			  AND status = 'waiting'
			  AND project_id = $2
			ORDER BY requested_at ASC
			LIMIT 1000`
		args = []any{escapedPrefix, projectID}
	} else {
		query = `
			SELECT id, event_key, project_id, environment_id, source_type,
			       workflow_run_id, workflow_step_run_id, job_run_id,
			       status, request_payload, response_payload,
			       timeout_secs, requested_at, received_at, expires_at, error,
			       notify_url, notify_status, trigger_type, sent_by
			FROM event_triggers
			WHERE event_key LIKE $1 ESCAPE '\'
			  AND status = 'waiting'
			ORDER BY requested_at ASC
			LIMIT 1000`
		args = []any{escapedPrefix}
	}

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
		       et.notify_url, et.notify_status, et.trigger_type, et.sent_by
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
		       et.notify_url, et.notify_status, et.trigger_type, et.sent_by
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

// TimeOutEventWait marks an expired event wait of a job run timed out and ends the run it holds, in
// one transaction under the run's row lock: a crash leaves both for the next pass, never a run
// waiting on a closed wait. Only a run the wait still holds is ended, waiting or paused. It reports
// false when the wait had already closed.
func (q *Queries) TimeOutEventWait(ctx context.Context, triggerID, runID string) (bool, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.TimeOutEventWait")
	defer span.End()

	if _, ok := q.db.(TxBeginner); !ok {
		return false, fmt.Errorf("time out event wait requires transaction support: %w", ErrTransactionUnsupported)
	}
	var closed bool
	err := q.withTx(ctx, func(txQ *Queries) error {
		closed = false
		state, found, err := txQ.lockRun(ctx, runID)
		if err != nil {
			return err
		}
		err = txQ.UpdateEventTriggerStatusFrom(ctx, triggerID, domain.EventTriggerStatusWaiting,
			domain.EventTriggerStatusTimedOut, nil, nil, "event trigger timed out")
		if errors.Is(err, ErrEventTriggerConflict) {
			return nil
		}
		if err != nil {
			return fmt.Errorf("mark event trigger timed out: %w", err)
		}
		closed = true
		if !found || (state != domain.RunStateWaiting && state != domain.RunStatePaused) {
			return nil
		}
		crashpoint.Hit(crashpoint.StoreBeforeWaitedRunTimeout)
		if err := txQ.UpdateRunStatus(ctx, runID, state, domain.RunStateTimedOut, map[string]any{
			"finished_at": time.Now(),
			"error":       "event trigger timed out",
		}); err != nil {
			return fmt.Errorf("time out waiting run: %w", err)
		}
		return nil
	})
	if err != nil {
		return false, err
	}
	return closed, nil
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

// ReceiveSpawnWait closes the wait a parent holds on one child that has finished, and queues the
// parent again once it waits on nothing else. A child nobody waits for changes nothing, and so
// does one whose wait has already closed.
func (q *Queries) ReceiveSpawnWait(ctx context.Context, parentRunID, childRunID string) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ReceiveSpawnWait")
	defer span.End()

	if _, ok := q.db.(TxBeginner); !ok {
		return fmt.Errorf("receive spawn wait requires transaction support: %w", ErrTransactionUnsupported)
	}
	return q.withTx(ctx, func(txQ *Queries) error {
		// The row lock orders the children of one parent: the next one reads what this one
		// closed. Without it two that end at once each leave the resume to the other.
		state, found, err := txQ.lockRun(ctx, parentRunID)
		if err != nil || !found {
			return err
		}
		closed, err := txQ.db.Exec(ctx, `
			UPDATE event_triggers SET status = 'canceled', error = 'child run finished'
			WHERE job_run_id = $1 AND status = 'waiting' AND event_key = $2`,
			parentRunID, domain.SpawnAwaitEventKeyPrefix+childRunID)
		if err != nil {
			return fmt.Errorf("close child wait: %w", err)
		}
		if closed.RowsAffected() == 0 || state != domain.RunStateWaiting {
			return nil
		}
		var open bool
		err = txQ.db.QueryRow(ctx,
			`SELECT EXISTS (SELECT 1 FROM event_triggers WHERE job_run_id = $1 AND status = 'waiting')`,
			parentRunID).Scan(&open)
		if err != nil {
			return fmt.Errorf("read open waits: %w", err)
		}
		if open {
			return nil
		}
		return txQ.UpdateRunStatus(ctx, parentRunID, domain.RunStateWaiting, domain.RunStateQueued, map[string]any{
			"started_at":    nil,
			"finished_at":   nil,
			"next_retry_at": nil,
		})
	})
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
