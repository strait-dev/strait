package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel"

	"strait/internal/dbscan"
	"strait/internal/domain"
)

const (
	// eventBarrierTimeout bounds how long the delivery of an event waits for the transactions that
	// are opening a wait on its key. The delivery is tried again after it.
	eventBarrierTimeout = time.Second
	// eventPrefixKeyLimit is the most keys one send by prefix reaches.
	eventPrefixKeyLimit = 1000
)

// eventKeyLock is the advisory lock key of an event key, given the SQL of the project and the key.
func eventKeyLock(project, key string) string {
	return "hashtextextended('event-key:' || " + project + "::text || ':' || " + key + "::text, 0)"
}

// waitJobMoved is the SQL condition that the job of the run r left the environment its wait w was opened in.
const waitJobMoved = `(w.job_run_id IS NOT NULL AND EXISTS (
	SELECT 1 FROM jobs j WHERE j.id = r.definition_id AND j.environment_id IS DISTINCT FROM w.environment_id))`

// waitMayUse is the SQL condition that the wait w of the run r may take the event e: the key is the
// same, the event came after the run was created, its sender reaches the wait, and no wait of the
// run has used it. A sender bound to one environment also needs the job of the run to be in it now,
// because the run starts again with what its job has now. An event for every environment leaves out the
// waits that a sender of an excepted environment reaches by that rule.
const waitMayUse = `
	e.project_id = w.project_id AND e.event_key = w.event_key AND e.received_at >= r.created_at
	AND CASE WHEN e.any_environment
		THEN (w.environment_id = ANY(e.except_environment_ids)) IS NOT TRUE OR ` + waitJobMoved + `
		ELSE e.environment_id IS NOT DISTINCT FROM w.environment_id AND NOT ` + waitJobMoved + ` END
	AND CASE WHEN w.source_type = 'pipeline_step' THEN e.reaches_pipelines ELSE e.reaches_jobs END
	AND NOT EXISTS (SELECT 1 FROM run_waits u WHERE u.run_id = w.run_id AND u.matched_event_id = e.id)`

// holdEventKey takes the key of an event wait shared until the transaction ends. The delivery of an
// event takes the key alone for an instant before it reads the open waits, so a wait that is being
// opened either sees the event or is seen by its delivery. The wait must be written by a statement
// of its own after this one, which reads what was committed while the lock was awaited.
func (q *Queries) holdEventKey(ctx context.Context, projectID, eventKey string) error {
	return Defer(ctx, q.db, Deferred{
		SQL:  `SELECT pg_advisory_xact_lock_shared(` + eventKeyLock("$1", "$2") + `)`,
		Args: []any{projectID, eventKey},
	})
}

// SendKeyEvent stores an event for the waits on its key and asks for its delivery, in one statement.
// The waits are woken by the timer leader after the commit.
func (q *Queries) SendKeyEvent(ctx context.Context, scope ProjectScope, event *domain.KeyEvent) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.SendKeyEvent")
	defer span.End()

	q, projectID, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return fmt.Errorf("send event: %w", err)
	}
	if err := scope.Stamp(&event.ProjectID); err != nil {
		return fmt.Errorf("send event: %w", err)
	}
	if event.ID == "" {
		event.ID = uuid.Must(uuid.NewV7()).String()
	}
	if _, err := q.db.Exec(ctx, `
		WITH stored AS (
			INSERT INTO events (id, project_id, event_key, payload, environment_id, any_environment,
				reaches_jobs, reaches_pipelines, sent_by, received_at, except_environment_ids, send_key)
			VALUES ($1, $2, $3, $4::jsonb, $5, $6, $7, $8, $9, clock_timestamp(), $10::uuid[], $11)
			RETURNING id, project_id, environment_id
		)`+workflowEventTimerEffect("stored")+`
		`+timerInsert(`SELECT 'event_delivery', id::text, project_id, environment_id, now() FROM stored`),
		event.ID, projectID, event.EventKey, inboundEventPayload(event.Payload), dbscan.NilIfEmptyString(event.Reach.EnvironmentID),
		event.Reach.AnyEnvironment, event.Reach.Jobs, event.Reach.Pipelines, event.SentBy, event.Reach.ExceptEnvironmentIDs,
		dbscan.NilIfEmptyString(event.SendKey)); err != nil {
		return fmt.Errorf("send event: %w", err)
	}
	return nil
}

// AddressEvent gives an event that was just accepted the key of the waits it is also for, and asks for its
// delivery. Call it in the transaction that accepted the event. An event that has its key keeps it and its
// reach: what a later sender of the same event has for the waits it reaches is an event of its own
// (SendKeyEvent), because it has that sender's payload.
func (q *Queries) AddressEvent(ctx context.Context, scope ProjectScope, event *domain.KeyEvent) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.AddressEvent")
	defer span.End()

	q, projectID, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return fmt.Errorf("address event: %w", err)
	}
	var found bool
	if err := q.db.QueryRow(ctx, `
		WITH addressed AS (
			UPDATE events SET event_key = $3, environment_id = $4::uuid, any_environment = $5, reaches_jobs = $6,
				reaches_pipelines = $7, sent_by = $8, received_at = clock_timestamp(), send_key = $9
			WHERE project_id = $1 AND id = $2 AND event_key IS NULL
			RETURNING id, project_id, environment_id
		)`+workflowEventTimerEffect("addressed")+`,
		timer AS (`+timerInsert(`SELECT 'event_delivery', id::text, project_id, environment_id, now() FROM addressed`)+`)
		SELECT EXISTS (SELECT 1 FROM events WHERE project_id = $1 AND id = $2)`,
		projectID, event.ID, event.EventKey, dbscan.NilIfEmptyString(event.Reach.EnvironmentID), event.Reach.AnyEnvironment,
		event.Reach.Jobs, event.Reach.Pipelines, event.SentBy, dbscan.NilIfEmptyString(event.SendKey)).Scan(&found); err != nil {
		return fmt.Errorf("address event: %w", err)
	}
	if !found {
		return fmt.Errorf("address event: %w", ErrInboundEventNotFound)
	}
	return nil
}

// PrefixSend is what one send by prefix did. When More is set, keys of the prefix after Next still
// have an open wait: the caller sends again with Next as the cursor to reach them.
type PrefixSend struct {
	Sent int64
	More bool
	Next string
}

// eventSendWindow is how long the events of one send key belong to one send, as long as a dedupe key names one event.
const eventSendWindow = 24 * time.Hour

// sentBefore is the SQL condition of sendPrefixEvents that the event p belongs to the same send.
const sentBefore = `p.project_id = $1 AND p.send_key = $11 AND p.received_at > now() - $12::bigint * interval '1 microsecond'`

// SendPrefixEvents stores one event for each key with the prefix that an open wait the sender reaches
// has now and that sorts after the cursor, at most eventPrefixKeyLimit, in key order. The keys of the
// server (domain.SpawnAwaitEventKeyPrefix) are never among them, whatever the prefix. An empty cursor
// starts at the first key. When keys are left, More is set and Next is the last key stored: a send
// with it as the cursor starts right after, so a series of sends reaches every key once and no wait
// gets the same send twice. The statement takes no lock on a wait: one opening on a key meets the event
// through the key lock of its own opening, as with a send by key.
//
// Senders with the same send key may reach different waits, and each follows its own pages. A wait that one
// of the others stored an event for is left out, so it gets the send once. Two sends of one send key at the
// same moment would not see each other, so the later one gets ErrInboundEventInFlight.
func (q *Queries) SendPrefixEvents(ctx context.Context, scope ProjectScope, prefix, after string, event *domain.KeyEvent) (PrefixSend, error) {
	return q.sendPrefixEvents(ctx, scope, prefix, after, event, eventPrefixKeyLimit)
}

// holdSend takes the send key until the transaction ends, or returns ErrInboundEventInFlight at once.
func (q *Queries) holdSend(ctx context.Context, projectID, sendKey string) error {
	if sendKey == "" {
		return nil
	}
	var held bool
	if err := q.db.QueryRow(ctx, `SELECT pg_try_advisory_xact_lock(hashtextextended('event-send:' || $1::text || ':' || $2::text, 0))`,
		projectID, sendKey).Scan(&held); err != nil {
		return fmt.Errorf("lock the send: %w", err)
	}
	if !held {
		return ErrInboundEventInFlight
	}
	return nil
}

func (q *Queries) sendPrefixEvents(ctx context.Context, scope ProjectScope, prefix, after string, event *domain.KeyEvent, limit int) (PrefixSend, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.SendPrefixEvents")
	defer span.End()

	q, projectID, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return PrefixSend{}, fmt.Errorf("send events by prefix: %w", err)
	}
	if err := q.holdSend(ctx, projectID, event.SendKey); err != nil {
		return PrefixSend{}, fmt.Errorf("send events by prefix: %w", err)
	}
	var result PrefixSend
	var next *string
	err = q.db.QueryRow(ctx, `
		WITH found AS (
			SELECT DISTINCT w.event_key FROM run_waits w
			WHERE w.project_id = $1 AND w.status = 'waiting' AND w.trigger_type = 'event'
			  AND w.event_key LIKE $2 ESCAPE '\'
			  AND w.event_key > $10
			  AND NOT starts_with(w.event_key, '`+domain.SpawnAwaitEventKeyPrefix+`')
			  AND ($5::boolean OR w.environment_id IS NOT DISTINCT FROM $4::uuid)
			  AND CASE WHEN w.source_type = 'pipeline_step' THEN $7::boolean ELSE $6::boolean END
			  AND ($11::text IS NULL OR NOT EXISTS (
				SELECT 1 FROM events p WHERE `+sentBefore+` AND p.event_key = w.event_key
				  AND CASE WHEN $5 THEN NOT p.any_environment AND p.environment_id IS NOT DISTINCT FROM w.environment_id
				      ELSE p.any_environment END))
			  AND `+liveProject("$1")+`
			ORDER BY w.event_key LIMIT $9 + 1
		),
		keys AS (SELECT event_key FROM found ORDER BY event_key LIMIT $9),
		stored AS (
			INSERT INTO events (id, project_id, event_key, payload, environment_id, any_environment,
				reaches_jobs, reaches_pipelines, sent_by, received_at, send_key, except_environment_ids)
			SELECT uuidv7(), $1, k.event_key, $3::jsonb, $4, $5, $6, $7, $8, clock_timestamp(), $11,
				(SELECT array_agg(DISTINCT p.environment_id) FROM events p
				 WHERE $5 AND `+sentBefore+` AND p.event_key = k.event_key AND p.environment_id IS NOT NULL)
			FROM keys k
			RETURNING id, project_id, environment_id
		)`+workflowEventTimerEffect("stored")+`,
		timer AS (`+timerInsert(`SELECT 'event_delivery', id::text, project_id, environment_id, now() FROM stored`)+`)
		SELECT (SELECT count(*) FROM keys), (SELECT count(*) FROM found) > $9, (SELECT max(event_key) FROM keys)`,
		projectID, escapeLikePattern(prefix)+"%", inboundEventPayload(event.Payload), dbscan.NilIfEmptyString(event.Reach.EnvironmentID),
		event.Reach.AnyEnvironment, event.Reach.Jobs, event.Reach.Pipelines, event.SentBy, limit, after,
		dbscan.NilIfEmptyString(event.SendKey), eventSendWindow.Microseconds(),
	).Scan(&result.Sent, &result.More, &next)
	if err != nil {
		return PrefixSend{}, fmt.Errorf("send events by prefix: %w", err)
	}
	if result.More && next != nil {
		result.Next = *next
	}
	return result, nil
}

// NextWaitsOfEvents returns the open waits that the given events may end and that their deliveries
// have not looked at, at most limit of them, and moves each delivery past the ones it returns. An
// event with waits left gets its delivery timer again, and one without is delivered. The caller
// commits that together with what it does with the waits.
//
// It first waits for every transaction that is opening a wait on the keys, which is why it must run
// before the transaction locks a run: those transactions hold the rows of their runs.
func (q *Queries) NextWaitsOfEvents(ctx context.Context, eventIDs []string, limit int) ([]string, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.NextWaitsOfEvents")
	defer span.End()

	if len(eventIDs) == 0 {
		return nil, nil
	}
	if err := q.passEventKeys(ctx, eventIDs); err != nil {
		return nil, err
	}
	// run-kinds: job, workflow, agent, external, pipeline. A wait of any run.
	rows, err := q.db.Query(ctx, `
		WITH due AS (
			SELECT * FROM events WHERE id = ANY($1::uuid[]) AND event_key IS NOT NULL AND delivered_at IS NULL
		),
		found AS (
			SELECT e.id AS event_id, o.id AS wait_id
			FROM due e CROSS JOIN LATERAL (
				SELECT w.id FROM run_waits w
				JOIN runs r ON r.id = w.run_id
				WHERE w.status = 'waiting' AND w.trigger_type = 'event' AND w.id > e.delivery_cursor AND `+waitMayUse+`
				ORDER BY w.id
				LIMIT $2
			) o
		),
		looked AS (
			SELECT e.id, count(f.wait_id) AS waits, max(f.wait_id) AS last_wait
			FROM due e LEFT JOIN found f ON f.event_id = e.id GROUP BY e.id
		),
		moved AS (
			UPDATE events e
			SET delivery_cursor = COALESCE(l.last_wait, e.delivery_cursor),
			    delivered_at = CASE WHEN l.waits < $2 THEN now() END
			FROM looked l WHERE e.id = l.id
			RETURNING e.id, e.project_id, e.environment_id, e.delivered_at
		),
		again AS (`+timerInsert(`SELECT 'event_delivery', id::text, project_id, environment_id, now()
			FROM moved WHERE delivered_at IS NULL`)+`)
		SELECT DISTINCT wait_id FROM found ORDER BY wait_id`, eventIDs, max(limit/len(eventIDs), 1))
	if err != nil {
		return nil, fmt.Errorf("next waits of events: %w", err)
	}
	waits, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return nil, fmt.Errorf("next waits of events: %w", err)
	}
	return waits, nil
}

// passEventKeys waits until no transaction that began to open a wait on the keys of the events is
// still running. It takes each key alone and gives it back at once: a rollback to the savepoint
// frees the locks, so the transaction holds no key when it goes on to lock runs.
func (q *Queries) passEventKeys(ctx context.Context, eventIDs []string) error {
	batch := &pgx.Batch{}
	batch.Queue("SAVEPOINT event_keys")
	batch.Queue("SET LOCAL lock_timeout = " + strconv.FormatInt(eventBarrierTimeout.Milliseconds(), 10))
	batch.Queue(`SELECT pg_advisory_xact_lock(k.lock) FROM (
		SELECT DISTINCT `+eventKeyLock("project_id", "event_key")+` AS lock
		FROM events WHERE id = ANY($1::uuid[]) AND event_key IS NOT NULL AND delivery_cursor = ''
		ORDER BY 1) k`, eventIDs)
	batch.Queue("ROLLBACK TO SAVEPOINT event_keys")
	batch.Queue("RELEASE SAVEPOINT event_keys")
	err := q.sendBatch(ctx, batch, func(results pgx.BatchResults) error { return drain(results, batch.Len()) })
	if err != nil {
		return fmt.Errorf("pass event keys: %w", err)
	}
	return nil
}

// ArmEventMatches gives each wait a timer that looks for its event on its own, so that one wait whose
// run cannot move does not hold back the others an event wakes.
func (q *Queries) ArmEventMatches(ctx context.Context, waitIDs []string) error {
	if _, err := q.db.Exec(ctx, timerInsert(`SELECT 'event_match', id, project_id, environment_id, now()
		FROM run_waits WHERE id = ANY($1::text[]) AND status = 'waiting'`), waitIDs); err != nil {
		return fmt.Errorf("arm event matches: %w", err)
	}
	return nil
}

// EventCandidate is an event that one open wait may take. The candidates of a run come together, its
// longest open wait first, and those of a wait come oldest event first.
type EventCandidate struct {
	WaitID     string
	RunID      string
	Filter     json.RawMessage
	EventID    string
	ReceivedAt time.Time
}

// ListEventCandidates returns, for each of the waits that is still open, the next events it may take:
// at most perWait, oldest first. The caller holds the rows of their runs, so what it reads stays true.
// With a delivery, only events not yet delivered and those in delivering are read; every other one was
// looked at when the wait opened or when it was delivered itself.
func (q *Queries) ListEventCandidates(ctx context.Context, waitIDs, delivering []string, perWait int, after *EventCandidate) ([]EventCandidate, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListEventCandidates")
	defer span.End()

	args := sqlArgs{waitIDs, perWait}
	var narrowed string
	if delivering != nil {
		narrowed += " AND (e.delivered_at IS NULL OR e.id = ANY(" + args.add(delivering) + "::uuid[]))"
	}
	if after != nil {
		narrowed += " AND (e.received_at, e.id) > (" + args.add(after.ReceivedAt) + ", " + args.add(after.EventID) + "::uuid)"
	}
	// A job run takes its event only while it waits; a pipeline run also while it is paused.
	rows, err := q.db.Query(ctx, `
		SELECT w.id, w.run_id::text, w.filter_expr, c.id::text, c.received_at
		FROM run_waits w
		JOIN runs r ON r.id = w.run_id
		CROSS JOIN LATERAL (
			SELECT e.id, e.received_at FROM events e
			WHERE `+waitMayUse+narrowed+`
			ORDER BY e.received_at, e.id LIMIT $2
		) c
		WHERE w.id = ANY($1::text[]) AND w.status = 'waiting' AND w.trigger_type = 'event'
		  AND (r.state = 'waiting' OR (r.kind = 'pipeline' AND r.state IN ('running', 'paused')))
		ORDER BY w.run_id, w.requested_at, w.id, c.received_at, c.id`, args...)
	if err != nil {
		return nil, fmt.Errorf("list event candidates: %w", err)
	}
	candidates, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (EventCandidate, error) {
		var c EventCandidate
		return c, row.Scan(&c.WaitID, &c.RunID, &c.Filter, &c.EventID, &c.ReceivedAt)
	})
	if err != nil {
		return nil, fmt.Errorf("list event candidates: %w", err)
	}
	return candidates, nil
}

// GetEventPayload returns the payload of a stored event, empty when it has none.
func (q *Queries) GetEventPayload(ctx context.Context, eventID string) (json.RawMessage, error) {
	var payload []byte
	err := q.db.QueryRow(ctx, `SELECT payload FROM events WHERE id = $1`, eventID).Scan(&payload)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return nil, fmt.Errorf("get event payload: %w", err)
	}
	return payload, nil
}

// EventMatch is a wait and the event that ends it.
type EventMatch struct {
	WaitID  string
	EventID string
}

// ReceiveEvents ends each wait with its event in one statement and completes the pipeline steps
// behind them. A job run goes back to the queue in the same transaction with the event as its
// checkpoint, and its other open waits are canceled. It returns the waits that got an event, without
// their payloads: a batch holds one copy of the event for each of them. The caller holds the rows of
// the runs.
func (q *Queries) ReceiveEvents(ctx context.Context, matches []EventMatch) ([]domain.EventTrigger, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ReceiveEvents")
	defer span.End()

	if len(matches) == 0 {
		return nil, nil
	}
	waits, events := make([]string, len(matches)), make([]string, len(matches))
	for i, match := range matches {
		waits[i], events[i] = match.WaitID, match.EventID
	}
	rows, err := q.db.Query(ctx, `
		WITH fired AS (
			UPDATE run_waits t
			SET status = 'received', received_at = now(), updated_at = now(), error = NULL,
			    matched_event_id = e.id, response_payload = e.payload, sent_by = e.sent_by
			FROM unnest($1::text[], $2::uuid[]) AS m(wait_id, event_id)
			JOIN events e ON e.id = m.event_id
			WHERE t.id = m.wait_id AND t.status = 'waiting'
			RETURNING t.*
		),
		closed AS (
			UPDATE run_waits o SET status = 'canceled', error = 'job run resumed', updated_at = now()
			WHERE o.job_run_id IN (SELECT job_run_id FROM fired) AND o.status = 'waiting' AND o.id <> ALL($1::text[])
		),
		steps AS (
			UPDATE pipeline_step_runs s SET status = 'completed', finished_at = now(), output = f.response_payload
			FROM fired f
			WHERE s.id = f.pipeline_step_run_id AND s.status NOT IN ('completed', 'failed', 'skipped', 'canceled')
		),
		checkpoints AS (
			INSERT INTO run_checkpoints (id, run_id, sequence, source, state)
			SELECT uuidv7(), f.job_run_id,
			       (SELECT COALESCE(max(c.sequence), 0) FROM run_checkpoints c WHERE c.run_id = f.job_run_id)
			           + row_number() OVER (PARTITION BY f.job_run_id ORDER BY f.requested_at, f.id),
			       'event_trigger', f.response_payload
			FROM fired f WHERE f.job_run_id IS NOT NULL AND f.response_payload IS NOT NULL
		)
		SELECT id, event_key, project_id, environment_id, source_type,
		       pipeline_run_id, pipeline_step_run_id, job_run_id,
		       status, request_payload, NULL::jsonb,
		       timeout_secs, requested_at, received_at, expires_at, error,
		       notify_url, notify_status, trigger_type, sent_by, filter_expr
		FROM fired ORDER BY id`, waits, events)
	if err != nil {
		return nil, fmt.Errorf("receive events: %w", err)
	}
	received, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (domain.EventTrigger, error) {
		trigger, err := scanEventTrigger(row)
		if err != nil {
			return domain.EventTrigger{}, err
		}
		return *trigger, nil
	})
	if err != nil {
		return nil, fmt.Errorf("receive events: %w", err)
	}
	return received, nil
}

// LockRunOfEventWait locks what holds the wait: its pipeline run, or its job run. Whatever ends a wait
// takes that row before it writes the wait.
func (q *Queries) LockRunOfEventWait(ctx context.Context, waitID string) error {
	if err := q.LockPipelineRunsOfTimers(ctx, []Timer{{Kind: TimerEventMatch, SubjectID: waitID}}); err != nil {
		return err
	}
	return q.LockRunsOfEventWaits(ctx, []string{waitID})
}
