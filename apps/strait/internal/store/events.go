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

// selectRunEvents lists the events of the run bound to $1.
const selectRunEvents = `
		SELECT id, run_id, type, level, message, data, created_at
		FROM run_events
		WHERE run_id = $1`

// timelineEventsSQL appends events to the timeline of the run `held` selects, counting them
// against the cap of 10,000. It locks that run without writing it: the check `held` makes still
// holds when the events commit, and a state move cannot count between the check and the count.
// $1 to $5 are the events as arrays; `held` binds from $6, the run. It returns the time the rows
// carry and how many events were kept, and no row when `held` selects no run.
func timelineEventsSQL(held string) string {
	// run-kinds: job, workflow, agent, external. A claim, a run token or the job run of a step names it.
	return `
		WITH held AS (
			SELECT r.id FROM runs r WHERE ` + held + ` FOR NO KEY UPDATE
		),
		counted AS (
			INSERT INTO run_timeline_counts AS c (run_id, events, dropped)
			SELECT h.id, LEAST(cardinality($1::uuid[]), 10001), GREATEST(cardinality($1::uuid[]) - 10000, 0)
			FROM held h
			ON CONFLICT (run_id) DO UPDATE SET
				events = LEAST(c.events + cardinality($1::uuid[]), 10001),
				dropped = c.dropped + GREATEST(c.events + cardinality($1::uuid[]) - GREATEST(c.events, 10000), 0)
			RETURNING new.run_id, COALESCE(old.events, 0) AS before, COALESCE(old.dropped, 0) AS dropped_before
		),
		inserted AS (
			INSERT INTO run_events (id, run_id, type, level, message, data)
			SELECT e.id, c.run_id,
			       CASE WHEN c.before + e.n <= 10000 THEN e.type ELSE 'timeline_truncated' END,
			       CASE WHEN c.before + e.n <= 10000 THEN e.level ELSE 'info' END,
			       CASE WHEN c.before + e.n <= 10000 THEN e.message
			            ELSE 'timeline is full; later events are dropped' END,
			       CASE WHEN c.before + e.n <= 10000 THEN COALESCE(e.data::jsonb, '{}'::jsonb)
			            ELSE '{}'::jsonb END
			FROM counted c,
			     unnest($1::uuid[], $2::text[], $3::text[], $4::text[], $5::text[])
			         WITH ORDINALITY AS e(id, type, level, message, data, n)
			WHERE c.before + e.n <= 10000
			   OR (c.dropped_before = 0 AND e.n = GREATEST(10000 - c.before, 0) + 1)
		)
		SELECT now(), LEAST(GREATEST(10000 - c.before, 0), cardinality($1::uuid[])) FROM counted c`
}

// timelineEventArgs binds events of one run to $1 to $6 of timelineEventsSQL, giving each event
// without an id one that sorts in the order given.
func timelineEventArgs(runID string, events []*domain.RunEvent) []any {
	var (
		ids      = make([]string, len(events))
		types    = make([]string, len(events))
		levels   = make([]*string, len(events))
		messages = make([]string, len(events))
		data     = make([]*string, len(events))
	)
	for i, event := range events {
		if event.ID == "" {
			event.ID = domain.NewIDString()
		}
		ids[i], types[i], messages[i] = event.ID, string(event.Type), event.Message
		if event.Level != "" {
			levels[i] = new(event.Level)
		}
		if len(event.Data) > 0 {
			data[i] = new(string(event.Data))
		}
	}
	return []any{ids, types, levels, messages, data, runID}
}

// insertTimelineEvents runs timelineEventsSQL and stamps the events with the time of their rows.
// It returns pgx.ErrNoRows when `held` selects no run.
func (q *Queries) insertTimelineEvents(ctx context.Context, held string, events []*domain.RunEvent, args []any) (int, error) {
	var (
		createdAt time.Time
		kept      int
	)
	if err := q.db.QueryRow(ctx, timelineEventsSQL(held), args...).Scan(&createdAt, &kept); err != nil {
		return 0, err
	}
	for _, event := range events {
		event.CreatedAt = createdAt
	}
	return kept, nil
}

// InsertEvent appends an event to a run's timeline. Past the cap the event is counted and
// dropped, and the call still succeeds.
func (q *Queries) InsertEvent(ctx context.Context, event *domain.RunEvent) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.InsertEvent")
	defer span.End()

	events := []*domain.RunEvent{event}
	_, err := q.insertTimelineEvents(ctx, "r.id = $6::uuid", events, timelineEventArgs(event.RunID, events))
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return fmt.Errorf("insert event: %w", ErrRunNotFound)
		}
		return fmt.Errorf("insert event: %w", err)
	}

	return nil
}

// InsertEventForActiveRun is InsertEvent for the holder of one attempt of a running or waiting
// run.
func (q *Queries) InsertEventForActiveRun(ctx context.Context, scope ProjectScope, event *domain.RunEvent, attempt int) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.InsertEventForActiveRun")
	defer span.End()

	_, err := q.insertActiveRunEvents(ctx, scope, event.RunID, []*domain.RunEvent{event}, attempt)
	return err
}

// InsertEventsForActiveRun is InsertEventForActiveRun for several events of one run, written in
// one statement and in the order given. It returns how many the timeline kept; the rest passed
// its cap.
func (q *Queries) InsertEventsForActiveRun(ctx context.Context, scope ProjectScope, runID string, events []*domain.RunEvent, attempt int) (int, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.InsertEventsForActiveRun")
	defer span.End()

	if len(events) == 0 {
		return 0, nil
	}
	for _, event := range events {
		event.RunID = runID
	}
	return q.insertActiveRunEvents(ctx, scope, runID, events, attempt)
}

func (q *Queries) insertActiveRunEvents(ctx context.Context, scope ProjectScope, runID string, events []*domain.RunEvent, attempt int) (int, error) {
	q, projectID, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return 0, fmt.Errorf("insert active run events: %w", err)
	}

	args := append(timelineEventArgs(runID, events), attempt, runClaimParam(ctx, runID), projectID)
	held := "r.id = $6::uuid AND r.attempt = $7 AND r.state IN ('running', 'waiting') AND " +
		runHeldClaim("r", 8) + " AND " + runOfProject("r", 9)
	kept, err := q.insertTimelineEvents(ctx, held, events, args)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return 0, q.refusedRunTokenWrite(ctx, scope, runID, attempt)
		}
		return 0, fmt.Errorf("insert active run events: %w", err)
	}

	return kept, nil
}

func (q *Queries) ListEvents(ctx context.Context, runID string, limit int, cursor *domain.PageCursor) ([]domain.RunEvent, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListEvents")
	defer span.End()

	query := selectRunEvents

	args := sqlArgs{runID}

	query += keysetAfter(&args, cursor, "created_at", "id", oldestFirst)
	query += keysetOrder("created_at", "id", oldestFirst) + " LIMIT " + args.add(limit)

	rows, err := q.db.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list events: %w", err)
	}
	defer rows.Close()

	events := make([]domain.RunEvent, 0, 16)
	for rows.Next() {
		event, err := scanRunEvent(rows)
		if err != nil {
			return nil, fmt.Errorf("list events scan: %w", err)
		}

		events = append(events, *event)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list events rows: %w", err)
	}

	return events, nil
}

func (q *Queries) ListEventsAsc(ctx context.Context, runID string, limit int, afterTime *time.Time, afterID string) ([]domain.RunEvent, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListEventsAsc")
	defer span.End()

	query := selectRunEvents

	args := []any{runID}
	param := 2

	if afterTime != nil {
		query += fmt.Sprintf(" AND (created_at > $%d OR (created_at = $%d AND id > $%d))", param, param, param+1)
		args = append(args, *afterTime, afterID)
		param += 2
	}

	query += fmt.Sprintf(" ORDER BY created_at ASC, id ASC LIMIT $%d", param)
	args = append(args, limit)

	rows, err := q.db.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list events asc: %w", err)
	}
	defer rows.Close()

	events := make([]domain.RunEvent, 0, 16)
	for rows.Next() {
		var event domain.RunEvent
		var level *string
		var data []byte

		err := rows.Scan(
			&event.ID,
			&event.RunID,
			&event.Type,
			&level,
			&event.Message,
			&data,
			&event.CreatedAt,
		)
		if err != nil {
			return nil, fmt.Errorf("list events asc scan: %w", err)
		}

		if level != nil {
			event.Level = *level
		}
		if data != nil {
			event.Data = json.RawMessage(data)
		}

		events = append(events, event)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list events asc rows: %w", err)
	}

	return events, nil
}

func (q *Queries) ListEventsByRunFiltered(ctx context.Context, runID, level, eventType string, limit int, cursor *domain.PageCursor) ([]domain.RunEvent, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListEventsByRunFiltered")
	defer span.End()

	baseQuery := selectRunEvents

	args := sqlArgs{runID}

	if level != "" {
		baseQuery += " AND level = " + args.add(level)
	}

	if eventType != "" {
		baseQuery += " AND type = " + args.add(eventType)
	}

	baseQuery += keysetAfter(&args, cursor, "created_at", "id", oldestFirst)
	baseQuery += keysetOrder("created_at", "id", oldestFirst) + " LIMIT " + args.add(limit)

	rows, err := q.db.Query(ctx, baseQuery, args...)
	if err != nil {
		return nil, fmt.Errorf("list events filtered: %w", err)
	}
	defer rows.Close()

	events := make([]domain.RunEvent, 0, 16)
	for rows.Next() {
		var event domain.RunEvent
		var lvl *string
		var data []byte

		err := rows.Scan(
			&event.ID, &event.RunID, &event.Type, &lvl,
			&event.Message, &data, &event.CreatedAt,
		)
		if err != nil {
			return nil, fmt.Errorf("list events filtered scan: %w", err)
		}
		if lvl != nil {
			event.Level = *lvl
		}
		if data != nil {
			event.Data = json.RawMessage(data)
		}
		events = append(events, event)
	}

	return events, rows.Err()
}

func scanRunEvent(row scanTarget) (*domain.RunEvent, error) {
	var event domain.RunEvent
	var level *string
	var data []byte
	if err := row.Scan(&event.ID, &event.RunID, &event.Type, &level, &event.Message, &data, &event.CreatedAt); err != nil {
		return nil, err
	}
	if level != nil {
		event.Level = *level
	}
	if data != nil {
		event.Data = json.RawMessage(data)
	}
	return &event, nil
}
