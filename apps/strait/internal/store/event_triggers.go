package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/samber/lo"
	"go.opentelemetry.io/otel"

	"strait/internal/dbscan"
	"strait/internal/domain"
)

// createEventTriggerSQL inserts a wait. A waiting one gets its timer in the same statement: a sleep ends when it is due, and every
// other wait times out. An event that came before the wait is taken by a timer that is due at once.
//
// run-kinds: job, workflow, agent, external, pipeline. A wait of any run.
var createEventTriggerSQL = `
		WITH created AS (
			INSERT INTO run_waits (
				id, event_key, project_id, environment_id, source_type,
				pipeline_run_id, pipeline_step_run_id, job_run_id,
				status, request_payload, response_payload,
				timeout_secs, requested_at, received_at, expires_at, error,
				notify_url, notify_status, trigger_type, sent_by, filter_expr
			)
			VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20, $21)
			RETURNING *
		),
		timer AS (` + timerInsert(`SELECT CASE WHEN trigger_type = 'sleep' THEN 'sleep' ELSE 'event_timeout' END, id, project_id, environment_id, expires_at
			FROM created WHERE status = 'waiting'
			UNION ALL
			SELECT 'event_match', w.id, w.project_id, w.environment_id, now()
			FROM created w JOIN runs r ON r.id = w.run_id
			WHERE $22 AND EXISTS (SELECT 1 FROM events e WHERE `+waitMayUse+`)`) + `)
		SELECT 1 FROM created`

// CreateEventTrigger inserts a new event trigger row.
func (q *Queries) CreateEventTrigger(ctx context.Context, trigger *domain.EventTrigger) error {
	q = q.forRecord(ctx, trigger.ProjectID)
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CreateEventTrigger")
	defer span.End()

	// An event may come at any time, so its key is held while the wait opens.
	forEvent := trigger.Status == domain.EventTriggerStatusWaiting && defaultIfEmpty(trigger.TriggerType, "event") == "event" &&
		!strings.HasPrefix(trigger.EventKey, domain.SpawnAwaitEventKeyPrefix)
	if forEvent {
		if err := q.holdEventKey(ctx, trigger.ProjectID, trigger.EventKey); err != nil {
			return fmt.Errorf("create event trigger: %w", err)
		}
	}

	if _, err := q.db.Exec(ctx, createEventTriggerSQL, append(eventTriggerArgs(trigger), forEvent)...); err != nil {
		return fmt.Errorf("create event trigger: %w", err)
	}

	return nil
}

func eventTriggerArgs(trigger *domain.EventTrigger) []any {
	return []any{
		trigger.ID,
		trigger.EventKey,
		trigger.ProjectID,
		dbscan.NilIfEmptyString(trigger.EnvironmentID),
		trigger.SourceType,
		dbscan.NilIfEmptyString(trigger.PipelineRunID),
		dbscan.NilIfEmptyString(trigger.PipelineStepRunID),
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
	}
}

// GetEventTriggerByEventKey retrieves the wait on an event key without a project
// predicate. Two projects may use one key, so this returns the wait of either of
// them. Use it only for the projectless internal-caller path; callers that have a
// project context must use GetEventTriggerByEventKeyForProject.
func (q *Queries) GetEventTriggerByEventKey(ctx context.Context, eventKey string) (*domain.EventTrigger, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetEventTriggerByEventKey")
	defer span.End()

	query := `
		SELECT id, event_key, project_id, environment_id, source_type,
		       pipeline_run_id, pipeline_step_run_id, job_run_id,
		       status, request_payload, response_payload,
		       timeout_secs, requested_at, received_at, expires_at, error,
		       notify_url, notify_status, trigger_type, sent_by, filter_expr
		FROM run_waits
		WHERE event_key = $1 ` + openWaitFirst + ` LIMIT 1`

	trigger, err := scanEventTrigger(q.db.QueryRow(ctx, query, eventKey))
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, nil //nolint:nilnil // No row is not an error; callers test for nil.
		}
		return nil, fmt.Errorf("get event trigger by event key: %w", err)
	}

	return trigger, nil
}

// openWaitFirst orders the waits on one key: the open ones first, and the newest of each.
const openWaitFirst = `ORDER BY (status = 'waiting') DESC, requested_at DESC, id DESC`

// GetEventTriggerByEventKeyForProject retrieves the wait of the project on an event key: the newest
// open one, or the newest of those that ended when none is open.
func (q *Queries) GetEventTriggerByEventKeyForProject(ctx context.Context, eventKey, projectID string) (*domain.EventTrigger, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetEventTriggerByEventKeyForProject")
	defer span.End()

	waits, err := q.listWaitsOfKey(ctx, eventKey, projectID, "", "", 1)
	if err != nil || len(waits) == 0 {
		return nil, err
	}
	return &waits[0], nil
}

// ListWaitsOfKeyScoped returns up to limit waits of the project and, when the scope has one, its
// environment on an event key: the open ones first, and the newest of each. triggerID, when set, names one
// of them.
func (q *Queries) ListWaitsOfKeyScoped(ctx context.Context, scope TenantScope, eventKey, triggerID string, limit int) ([]domain.EventTrigger, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListWaitsOfKeyScoped")
	defer span.End()

	projectID, environmentID, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("list waits of event key: %w", err)
	}
	return q.listWaitsOfKey(ctx, eventKey, projectID, environmentID, triggerID, limit)
}

func (q *Queries) listWaitsOfKey(ctx context.Context, eventKey, projectID, environmentID, triggerID string, limit int) ([]domain.EventTrigger, error) {
	rows, err := q.db.Query(ctx, `
		SELECT `+eventTriggerReturning+`
		FROM run_waits
		WHERE event_key = $1 AND project_id = $2 AND ($3::text = '' OR environment_id = NULLIF($3::text, '')::uuid)
		  AND ($5::text = '' OR id = $5)
		`+openWaitFirst+` LIMIT $4`, eventKey, projectID, environmentID, limit, triggerID)
	if err != nil {
		return nil, fmt.Errorf("list waits of event key: %w", err)
	}
	waits, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (domain.EventTrigger, error) {
		trigger, err := scanEventTrigger(row)
		if err != nil {
			return domain.EventTrigger{}, err
		}
		return *trigger, nil
	})
	if err != nil {
		return nil, fmt.Errorf("list waits of event key: %w", err)
	}
	return waits, nil
}

// GetEventTriggerByStepRunID retrieves an event trigger by its pipeline step run ID.
func (q *Queries) GetEventTriggerByStepRunID(ctx context.Context, stepRunID string) (*domain.EventTrigger, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetEventTriggerByStepRunID")
	defer span.End()

	return q.getEventTriggerByStepRunID(ctx, stepRunID, "")
}

// GetEventTriggerByStepRunIDScoped is GetEventTriggerByStepRunID for a trigger of the project.
func (q *Queries) GetEventTriggerByStepRunIDScoped(ctx context.Context, scope ProjectScope, stepRunID string) (*domain.EventTrigger, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetEventTriggerByStepRunIDScoped")
	defer span.End()

	projectID, _, err := bindScope(scope)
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
		       pipeline_run_id, pipeline_step_run_id, job_run_id,
		       status, request_payload, response_payload,
		       timeout_secs, requested_at, received_at, expires_at, error,
		       notify_url, notify_status, trigger_type, sent_by, filter_expr
		FROM run_waits
		WHERE pipeline_step_run_id = $1`
	if projectID != "" {
		project := args.add(projectID)
		query += " AND project_id = " + project + " AND " + liveProject(project)
	}

	trigger, err := scanEventTrigger(q.db.QueryRow(ctx, query, args...))
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, nil //nolint:nilnil // No row is not an error; callers test for nil.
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
		       pipeline_run_id, pipeline_step_run_id, job_run_id,
		       status, request_payload, response_payload,
		       timeout_secs, requested_at, received_at, expires_at, error,
		       notify_url, notify_status, trigger_type, sent_by, filter_expr
		FROM run_waits
		WHERE job_run_id = $1`

	trigger, err := scanEventTrigger(q.db.QueryRow(ctx, query, jobRunID))
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, nil //nolint:nilnil // No row is not an error; callers test for nil.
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
		UPDATE run_waits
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
		UPDATE run_waits
		SET status = $1,
		    response_payload = $2,
		    received_at = $3,
		    error = $4
		WHERE id = $5
		  AND status = $6`
	current := `SELECT status FROM run_waits WHERE id = $1`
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

// ListEventTriggersByProjectScoped returns the event triggers of the project, optionally filtered by
// status, pipeline run ID, and/or source type. A scope of one environment lists the triggers of that
// environment only, and a soft-deleted project lists none.
//
//nolint:maintidx // One filtered list statement and its rows.
func (q *Queries) ListEventTriggersByProjectScoped(ctx context.Context, scope TenantScope, status, pipelineRunID, sourceType string, limit int, cursor *domain.PageCursor) ([]domain.EventTrigger, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListEventTriggersByProjectScoped")
	defer span.End()

	projectID, environmentID, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("list event triggers by project: %w", err)
	}

	query := `
		SELECT id, event_key, project_id, environment_id, source_type,
		       pipeline_run_id, pipeline_step_run_id, job_run_id,
		       status, request_payload, response_payload,
		       timeout_secs, requested_at, received_at, expires_at, error,
		       notify_url, notify_status, trigger_type, sent_by, filter_expr
		FROM run_waits
		WHERE project_id = $1 AND ` + liveProject("$1")

	args := sqlArgs{projectID}

	if environmentID != "" {
		query += " AND environment_id = " + args.add(environmentID)
	}

	if status != "" {
		query += " AND status = " + args.add(status)
	}

	if pipelineRunID != "" {
		query += " AND pipeline_run_id = " + args.add(pipelineRunID)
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

// ListReceivedEventTriggersWithStaleSteps returns triggers that are marked 'received' but whose
// associated step run or job run is still in a non-terminal 'waiting' state. This indicates
// a crash between the trigger update and step/run completion (reconciliation target).
//
// A job run counts only while it is still on the start that opened the wait. A later start that is
// waiting, or a snoozed run, which has no start, waits on something else.
func (q *Queries) ListReceivedEventTriggersWithStaleSteps(ctx context.Context) ([]domain.EventTrigger, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListReceivedEventTriggersWithStaleSteps")
	defer span.End()

	// run-kinds: job, workflow, agent, external. A claim, a run token or the job run of a step names it.
	query := `
		(SELECT et.id, et.event_key, et.project_id, et.environment_id, et.source_type,
		       et.pipeline_run_id, et.pipeline_step_run_id, et.job_run_id,
		       et.status, et.request_payload, et.response_payload,
		       et.timeout_secs, et.requested_at, et.received_at, et.expires_at, et.error,
		       et.notify_url, et.notify_status, et.trigger_type, et.sent_by, et.filter_expr
		FROM run_waits et
		JOIN pipeline_step_runs wsr ON wsr.id = et.pipeline_step_run_id
		WHERE et.status = 'received'
		  AND et.source_type = 'pipeline_step'
		  AND wsr.status = 'waiting'
		  AND et.received_at < NOW() - INTERVAL '30 seconds'
		LIMIT 1000)

		UNION ALL

		(SELECT et.id, et.event_key, et.project_id, et.environment_id, et.source_type,
		       et.pipeline_run_id, et.pipeline_step_run_id, et.job_run_id,
		       et.status, et.request_payload, et.response_payload,
		       et.timeout_secs, et.requested_at, et.received_at, et.expires_at, et.error,
		       et.notify_url, et.notify_status, et.trigger_type, et.sent_by, et.filter_expr
		FROM run_waits et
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

// CancelEventTriggerByJobRun cancels any waiting event trigger for a given job run.
func (q *Queries) CancelEventTriggerByJobRun(ctx context.Context, jobRunID string) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CancelEventTriggerByJobRun")
	defer span.End()

	query := `
		UPDATE run_waits
		SET status = 'canceled', error = 'job run canceled'
		WHERE job_run_id = $1
		  AND status = 'waiting'`

	if _, err := q.db.Exec(ctx, query, jobRunID); err != nil {
		return fmt.Errorf("cancel event trigger for job run: %w", err)
	}

	return nil
}

// UpdateEventTriggerNotifyStatus updates only the notify_status field of an event trigger.
func (q *Queries) UpdateEventTriggerNotifyStatus(ctx context.Context, id, notifyStatus string) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.UpdateEventTriggerNotifyStatus")
	defer span.End()

	query := `UPDATE run_waits SET notify_status = $1 WHERE id = $2`
	tag, err := q.db.Exec(ctx, query, notifyStatus, id)
	if err != nil {
		return fmt.Errorf("update event trigger notify status: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("%w: %s", ErrEventTriggerNotFound, id)
	}
	return nil
}

// waitNotNeeded is the SQL condition that a run_waits row may go. The wait an event ended says that
// its run has used the event, so it stays until the run has ended.
//
// run-kinds: job, workflow, agent, external, pipeline. A wait of any run.
const waitNotNeeded = `(matched_event_id IS NULL OR NOT EXISTS (
	SELECT 1 FROM runs r WHERE r.id = run_waits.run_id AND r.finished_at IS NULL))`

// CountEventTriggersFinishedBefore counts what DeleteEventTriggersFinishedBefore deletes.
func (q *Queries) CountEventTriggersFinishedBefore(ctx context.Context, before time.Time) (int64, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CountEventTriggersFinishedBefore")
	defer span.End()

	// run-kinds: job, workflow, agent, external, pipeline. A wait of any run.
	query := `
		SELECT COUNT(*) FROM run_waits
		WHERE status IN ('received', 'timed_out', 'canceled')
		  AND COALESCE(received_at, expires_at) < $1 AND ` + waitNotNeeded

	var count int64
	if err := q.db.QueryRow(ctx, query, before).Scan(&count); err != nil {
		return 0, fmt.Errorf("count old event triggers: %w", err)
	}
	return count, nil
}

// DeleteEventTriggersFinishedBefore deletes ended event triggers older than the given time.
func (q *Queries) DeleteEventTriggersFinishedBefore(ctx context.Context, before time.Time, limit int) (int64, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.DeleteEventTriggersFinishedBefore")
	defer span.End()

	// run-kinds: job, workflow, agent, external, pipeline. A wait of any run.
	query := `
		DELETE FROM run_waits
		WHERE id IN (
			SELECT id FROM run_waits
			WHERE status IN ('received', 'timed_out', 'canceled')
			  AND COALESCE(received_at, expires_at) < $1 AND ` + waitNotNeeded + `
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

	projectID, environmentID, err := bindScope(scope)
	if err != nil {
		return 0, fmt.Errorf("count old project event triggers: %w", err)
	}

	// run-kinds: job, workflow, agent, external, pipeline. A wait of any run.
	query := `
		SELECT COUNT(*) FROM run_waits
		WHERE project_id = $1
		  AND ($2::text = '' OR environment_id = NULLIF($2::text, '')::uuid)
		  AND ` + liveProject("$1") + `
		  AND status IN ('received', 'timed_out', 'canceled')
		  AND COALESCE(received_at, expires_at) < $3 AND ` + waitNotNeeded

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

	// run-kinds: job, workflow, agent, external, pipeline. A wait of any run.
	query := `
		DELETE FROM run_waits
		WHERE id IN (
			SELECT id FROM run_waits
			WHERE project_id = $1
			  AND ($2::text = '' OR environment_id = NULLIF($2::text, '')::uuid)
			  AND ` + liveProject("$1") + `
			  AND status IN ('received', 'timed_out', 'canceled')
			  AND COALESCE(received_at, expires_at) < $3 AND ` + waitNotNeeded + `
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
	var pipelineRunID *string
	var pipelineStepRunID *string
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
		&pipelineRunID,
		&pipelineStepRunID,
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

	trigger.EnvironmentID = lo.FromPtr(environmentID)
	trigger.PipelineRunID = lo.FromPtr(pipelineRunID)
	trigger.PipelineStepRunID = lo.FromPtr(pipelineStepRunID)
	trigger.JobRunID = lo.FromPtr(jobRunID)
	trigger.RequestPayload = requestPayload
	trigger.ResponsePayload = responsePayload
	trigger.Error = lo.FromPtr(errText)
	trigger.NotifyURL = lo.FromPtr(notifyURL)
	trigger.NotifyStatus = lo.FromPtr(notifyStatus)
	trigger.TriggerType = lo.FromPtr(triggerType)
	trigger.SentBy = lo.FromPtr(sentBy)
	trigger.FilterExpr = filterExpr

	return &trigger, nil
}

// lockRun locks the row of a run for the rest of the transaction and returns its state. Every
// writer that changes a run and one of its event waits takes this lock before it writes the wait,
// so they cannot deadlock each other and each reads what the one before it committed. It reports
// false when the run, or its live project, does not exist.
func (q *Queries) lockRun(ctx context.Context, runID string) (domain.RunStateName, bool, error) {
	var state domain.RunStateName
	// run-kinds: job, workflow, agent, external. A claim, a run token or the job run of a step names it.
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
		// run-kinds: job, workflow, agent, external. A claim, a run token or the job run of a step names it.
		err = txQ.db.QueryRow(ctx, `
			SELECT t.response_payload FROM run_waits t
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
		`SELECT COUNT(*) FROM run_waits WHERE project_id = $1 AND status = 'waiting'`,
		projectID,
	).Scan(&count)
	if err != nil {
		return 0, fmt.Errorf("count active event triggers: %w", err)
	}
	return count, nil
}
