package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"strait/internal/dbscan"
	"strait/internal/domain"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel"
)

// insertTimelineEventSQL appends an event to the timeline of the run `where` selects, counting it
// against the cap. It returns no row when `where` selects no run.
func insertTimelineEventSQL(where string) string {
	return `
		WITH counted AS (
			UPDATE runs r SET ` + RunTimelineSet + `
			WHERE ` + where + `
			RETURNING r.id, r.timeline_events, r.timeline_dropped
		),
		inserted AS (
			INSERT INTO run_events (id, run_id, type, level, message, data)
			SELECT $1::uuid, c.id,
			       CASE WHEN c.timeline_events <= 10000 THEN $3::text ELSE 'timeline_truncated' END,
			       CASE WHEN c.timeline_events <= 10000 THEN $4::text ELSE 'info' END,
			       CASE WHEN c.timeline_events <= 10000 THEN $5::text
			            ELSE 'timeline is full; later events are dropped' END,
			       CASE WHEN c.timeline_events <= 10000 THEN COALESCE($6::jsonb, '{}'::jsonb)
			            ELSE '{}'::jsonb END
			FROM counted c
			WHERE c.timeline_events <= 10000 OR c.timeline_dropped = 1
			RETURNING created_at
		)
		SELECT COALESCE((SELECT created_at FROM inserted), now()) FROM counted`
}

func timelineEventArgs(event *domain.RunEvent) []any {
	if event.ID == "" {
		event.ID = uuid.Must(uuid.NewV7()).String()
	}
	return []any{
		event.ID,
		event.RunID,
		event.Type,
		dbscan.NilIfEmptyString(event.Level),
		event.Message,
		dbscan.NilIfEmptyRawMessage(event.Data),
	}
}

// InsertEvent appends an event to a run's timeline. Past the cap the event is counted and
// dropped, and the call still succeeds.
func (q *Queries) InsertEvent(ctx context.Context, event *domain.RunEvent) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.InsertEvent")
	defer span.End()

	args := timelineEventArgs(event)
	err := q.db.QueryRow(ctx, insertTimelineEventSQL("r.id = $2::uuid"), args...).Scan(&event.CreatedAt)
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

	q, projectID, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return fmt.Errorf("insert active run event: %w", err)
	}

	args := append(timelineEventArgs(event), attempt, runClaimParam(ctx, event.RunID), projectID)
	query := insertTimelineEventSQL("r.id = $2::uuid AND r.attempt = $7 AND r.state IN ('running', 'waiting') AND " +
		runHeldClaim("r", 8) + " AND " + runOfProject("r", 9))
	if err := q.db.QueryRow(ctx, query, args...).Scan(&event.CreatedAt); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return q.refusedRunTokenWrite(ctx, scope, event.RunID, attempt)
		}
		return fmt.Errorf("insert active run event: %w", err)
	}

	return nil
}

func (q *Queries) ListEvents(ctx context.Context, runID string, limit int, cursor *time.Time) ([]domain.RunEvent, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListEvents")
	defer span.End()

	query := `
		SELECT id, run_id, type, level, message, data, created_at
		FROM run_events
		WHERE run_id = $1`

	args := []any{runID}
	param := 2

	if cursor != nil {
		query += fmt.Sprintf(" AND created_at < $%d", param)
		args = append(args, *cursor)
		param++
	}

	query += fmt.Sprintf(" ORDER BY created_at ASC LIMIT $%d", param)
	args = append(args, limit)

	rows, err := q.db.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list events: %w", err)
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
			return nil, fmt.Errorf("list events scan: %w", err)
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
		return nil, fmt.Errorf("list events rows: %w", err)
	}

	return events, nil
}

func (q *Queries) ListEventsAsc(ctx context.Context, runID string, limit int, afterTime *time.Time, afterID string) ([]domain.RunEvent, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListEventsAsc")
	defer span.End()

	query := `
		SELECT id, run_id, type, level, message, data, created_at
		FROM run_events
		WHERE run_id = $1`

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

func (q *Queries) ListEventsByRunFiltered(ctx context.Context, runID string, level, eventType string, limit int, cursor *time.Time) ([]domain.RunEvent, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListEventsByRunFiltered")
	defer span.End()

	baseQuery := `
		SELECT id, run_id, type, level, message, data, created_at
		FROM run_events
		WHERE run_id = $1`

	args := []any{runID}
	param := 2

	if level != "" {
		baseQuery += fmt.Sprintf(" AND level = $%d", param)
		args = append(args, level)
		param++
	}

	if eventType != "" {
		baseQuery += fmt.Sprintf(" AND type = $%d", param)
		args = append(args, eventType)
		param++
	}

	if cursor != nil {
		baseQuery += fmt.Sprintf(" AND created_at < $%d", param)
		args = append(args, *cursor)
		param++
	}

	baseQuery += fmt.Sprintf(" ORDER BY created_at ASC LIMIT $%d", param)
	args = append(args, limit)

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
