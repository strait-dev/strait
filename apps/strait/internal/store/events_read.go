package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel"

	"strait/internal/domain"
)

// maxEndedWaits bounds the waits that the read of one event names.
const maxEndedWaits = 100

// StoredEventFilter narrows a list of events. Empty fields do not.
type StoredEventFilter struct {
	SourceID string
	EventKey string
	// From and To hold the time the event was received: at or after From, and before To.
	From   time.Time
	To     time.Time
	Limit  int
	Cursor *domain.PageCursor
}

// eventInReach is the clause over the events e that a list and a read share: the keys of the server stay
// out, and a scope of one environment has the events sent from it and those for every environment. An event
// that a project-wide sender gave to a source is one of these, because it starts the targets of every
// environment. One that leaves the waits of the environment to an earlier sender is not.
func eventInReach(args *sqlArgs, environmentID string) string {
	clause := ` AND (e.event_key IS NULL OR NOT starts_with(e.event_key, '` + domain.SpawnAwaitEventKeyPrefix + `'))`
	if environmentID == "" {
		return clause
	}
	own := args.add(environmentID)
	return clause + ` AND (e.environment_id = ` + own + `
		OR (e.environment_id IS NULL AND (e.any_environment OR e.event_key IS NULL)
			AND (` + own + ` = ANY(e.except_environment_ids)) IS NOT TRUE))`
}

// outcomesInReach is the expression of what the event e did, as far as the scope may know. For a scope of
// one environment it leaves out the targets of another one, and the run of a target that belongs to the
// whole project.
func outcomesInReach(args *sqlArgs, environmentID string) string {
	if environmentID == "" {
		return "e.outcomes"
	}
	own := args.add(environmentID)
	target := func(kind, table string) string {
		return `
			UNION ALL
			SELECT d.environment_id IS NOT NULL FROM ` + table + ` d
			WHERE o.value ->> 'target_type' = '` + kind + `' AND d.id = (o.value ->> 'target_id')::uuid
			  AND d.project_id = e.project_id AND (d.environment_id IS NULL OR d.environment_id = ` + own + `)`
	}
	return `(
		SELECT COALESCE(jsonb_agg(CASE WHEN t.own THEN o.value ELSE o.value - 'run_id' END ORDER BY o.ord), '[]'::jsonb)
		FROM jsonb_array_elements(e.outcomes) WITH ORDINALITY AS o(value, ord)
		CROSS JOIN LATERAL (
			SELECT true AS own WHERE NOT o.value ? 'target_id'` +
		target(string(domain.RunKindJob), "jobs") + target(string(domain.RunKindPipeline), "pipelines") +
		target(string(domain.RunKindWorkflow), "workflows") + `
		) t)`
}

const storedEventColumns = `e.id, e.project_id, COALESCE(e.source_id::text, ''), COALESCE(e.dedupe_key, ''), e.received_at,
	COALESCE(e.event_key, ''), COALESCE(e.environment_id::text, ''), e.sent_by, e.delivered_at`

func scanStoredEvent(row pgx.Row, event *domain.StoredEvent) error {
	var payload, outcomes []byte
	if err := row.Scan(&event.ID, &event.ProjectID, &event.SourceID, &event.DedupeKey, &event.ReceivedAt,
		&event.EventKey, &event.EnvironmentID, &event.SentBy, &event.DeliveredAt, &payload, &outcomes); err != nil {
		return err
	}
	event.Payload = payload
	if err := json.Unmarshal(outcomes, &event.Outcomes); err != nil {
		return fmt.Errorf("decode outcomes: %w", err)
	}
	return nil
}

// ListStoredEvents returns the events of the scope, newest first, with what each did for its targets. It
// leaves the payloads and the ended waits to GetStoredEvent, because a payload can be large.
func (q *Queries) ListStoredEvents(ctx context.Context, scope TenantScope, filter StoredEventFilter) ([]domain.StoredEvent, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListStoredEvents")
	defer span.End()

	projectID, environmentID, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("list events: %w", err)
	}
	args := sqlArgs{projectID}
	query := `SELECT ` + storedEventColumns + `, NULL::jsonb, ` + outcomesInReach(&args, environmentID) + `
		FROM events e WHERE e.project_id = $1 AND ` + liveProject("$1") + eventInReach(&args, environmentID)
	if filter.SourceID != "" {
		query += " AND e.source_id = " + args.add(filter.SourceID)
	}
	if filter.EventKey != "" {
		query += " AND e.event_key = " + args.add(filter.EventKey)
	}
	if !filter.From.IsZero() {
		query += " AND e.received_at >= " + args.add(filter.From)
	}
	if !filter.To.IsZero() {
		query += " AND e.received_at < " + args.add(filter.To)
	}
	query += keysetAfter(&args, filter.Cursor, "e.received_at", "e.id", newestFirst)
	query += keysetOrder("e.received_at", "e.id", newestFirst) + " LIMIT " + args.add(filter.Limit)
	rows, err := q.db.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list events: %w", err)
	}
	events, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (domain.StoredEvent, error) {
		var event domain.StoredEvent
		err := scanStoredEvent(row, &event)
		return event, err
	})
	if err != nil {
		return nil, fmt.Errorf("list events: %w", err)
	}
	return events, nil
}

// GetStoredEvent returns one event of the scope with its payload, what it did for its targets, and the waits
// it ended, or ErrInboundEventNotFound. A scope of one environment sees the waits of that environment.
func (q *Queries) GetStoredEvent(ctx context.Context, scope TenantScope, eventID string) (*domain.StoredEvent, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetStoredEvent")
	defer span.End()

	projectID, environmentID, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("get event: %w", err)
	}
	args := sqlArgs{projectID, eventID}
	var event domain.StoredEvent
	err = scanStoredEvent(q.db.QueryRow(ctx, `SELECT `+storedEventColumns+`, e.payload, `+outcomesInReach(&args, environmentID)+`
		FROM events e WHERE e.project_id = $1 AND e.id = $2 AND `+liveProject("$1")+eventInReach(&args, environmentID), args...), &event)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrInboundEventNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("get event: %w", err)
	}
	if event.EventKey == "" {
		return &event, nil
	}
	event.EndedWaits, err = q.listEndedWaits(ctx, projectID, environmentID, eventID)
	if err != nil {
		return nil, fmt.Errorf("get event: %w", err)
	}
	if len(event.EndedWaits) > maxEndedWaits {
		event.EndedWaits, event.MoreEndedWaits = event.EndedWaits[:maxEndedWaits], true
	}
	return &event, nil
}

// listEndedWaits returns the waits an event ended, at most one more than maxEndedWaits.
func (q *Queries) listEndedWaits(ctx context.Context, projectID, environmentID, eventID string) ([]domain.EndedWait, error) {
	args := sqlArgs{projectID, eventID, maxEndedWaits + 1}
	inReach := inEnvironment(&args, "w.environment_id", environmentID)
	// run-kinds: job, workflow, agent, external, pipeline. A run of any kind may wait for an event.
	rows, err := q.db.Query(ctx, `
		SELECT w.id, w.run_id::text FROM (
			SELECT id, run_id, environment_id FROM run_waits WHERE project_id = $1 AND matched_event_id = $2
			UNION ALL
			SELECT id::text, run_id, environment_id FROM workflow_run_waits WHERE project_id = $1 AND matched_event_id = $2
		) w
		JOIN runs r ON r.id = w.run_id AND r.project_id = $1
		WHERE `+visibleRun+inReach+`
		ORDER BY w.id LIMIT $3`, args...)
	if err != nil {
		return nil, fmt.Errorf("list ended waits: %w", err)
	}
	waits, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (domain.EndedWait, error) {
		var wait domain.EndedWait
		err := row.Scan(&wait.WaitID, &wait.RunID)
		return wait, err
	})
	if err != nil {
		return nil, fmt.Errorf("list ended waits: %w", err)
	}
	return waits, nil
}
