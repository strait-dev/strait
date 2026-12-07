package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"strait/internal/domain"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel"
)

// ErrInboundEventNotFound means the scope holds no such event.
var ErrInboundEventNotFound = errors.New("event not found")

// AcceptEvent stores event. When the source already holds an event with
// the same dedupe key received less than window ago, nothing is stored: event is
// replaced by the stored one and duplicate is true. An event without a dedupe key
// is always new.
//
// It must run in the transaction that dispatches the event. The row stays locked
// until that transaction ends, so a concurrent delivery of the same key waits and
// then sees the outcomes, and a dispatch that rolls back leaves no event behind.
func (q *Queries) AcceptEvent(ctx context.Context, scope ProjectScope, event *domain.InboundEvent, window time.Duration) (duplicate bool, err error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.AcceptEvent")
	defer span.End()

	projectID, _, err := bindScope(ctx, scope)
	if err != nil {
		return false, fmt.Errorf("accept event: %w", err)
	}
	if err := scope.Stamp(&event.ProjectID); err != nil {
		return false, fmt.Errorf("accept event: %w", err)
	}
	if event.ID == "" {
		event.ID = uuid.Must(uuid.NewV7()).String()
	}
	if event.DedupeKey != "" {
		// A key whose window passed names a new event.
		if _, err := q.db.Exec(ctx, `
			UPDATE events SET dedupe_key = NULL
			WHERE project_id = $1 AND source_id = $2 AND dedupe_key = $3
			  AND received_at <= NOW() - ($4::bigint * INTERVAL '1 microsecond')`,
			projectID, event.SourceID, event.DedupeKey, window.Microseconds()); err != nil {
			return false, fmt.Errorf("accept event: release key: %w", err)
		}
	}

	newID := event.ID
	row := q.db.QueryRow(ctx, `
		INSERT INTO events AS e (id, project_id, source_id, dedupe_key, payload)
		VALUES ($1, $2, $3, $4, $5::jsonb)
		ON CONFLICT (project_id, source_id, dedupe_key) WHERE dedupe_key IS NOT NULL
		DO UPDATE SET dedupe_key = e.dedupe_key
		RETURNING `+inboundEventColumns,
		newID, projectID, event.SourceID, nilIfEmpty(event.DedupeKey), inboundEventPayload(event.Payload))
	if err := scanInboundEvent(row, event); err != nil {
		return false, fmt.Errorf("accept event: %w", err)
	}
	return event.ID != newID, nil
}

// SetEventOutcomes records what the targets did with an event.
func (q *Queries) SetEventOutcomes(ctx context.Context, scope ProjectScope, eventID string, outcomes []domain.InboundEventOutcome) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.SetEventOutcomes")
	defer span.End()

	projectID, _, err := bindScope(ctx, scope)
	if err != nil {
		return fmt.Errorf("set event outcomes: %w", err)
	}
	if outcomes == nil {
		outcomes = []domain.InboundEventOutcome{}
	}
	encoded, err := json.Marshal(outcomes)
	if err != nil {
		return fmt.Errorf("set event outcomes: %w", err)
	}
	tag, err := q.db.Exec(ctx,
		`UPDATE events SET outcomes = $3::jsonb WHERE project_id = $1 AND id = $2`,
		projectID, eventID, string(encoded))
	if err != nil {
		return fmt.Errorf("set event outcomes: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return ErrInboundEventNotFound
	}
	return nil
}

// GetInboundEvent returns one event of the scope.
func (q *Queries) GetInboundEvent(ctx context.Context, scope ProjectScope, eventID string) (*domain.InboundEvent, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetInboundEvent")
	defer span.End()

	projectID, _, err := bindScope(ctx, scope)
	if err != nil {
		return nil, fmt.Errorf("get event: %w", err)
	}
	var event domain.InboundEvent
	row := q.db.QueryRow(ctx,
		`SELECT `+inboundEventColumns+` FROM events e WHERE project_id = $1 AND id = $2 AND `+liveProject("$1"),
		projectID, eventID)
	if err := scanInboundEvent(row, &event); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrInboundEventNotFound
		}
		return nil, fmt.Errorf("get event: %w", err)
	}
	return &event, nil
}

const inboundEventColumns = `e.id, e.project_id, e.source_id, e.dedupe_key, e.payload, e.outcomes, e.received_at`

func scanInboundEvent(row pgx.Row, event *domain.InboundEvent) error {
	var dedupeKey *string
	var payload, outcomes []byte
	if err := row.Scan(&event.ID, &event.ProjectID, &event.SourceID, &dedupeKey, &payload, &outcomes, &event.ReceivedAt); err != nil {
		return err
	}
	event.DedupeKey = ""
	if dedupeKey != nil {
		event.DedupeKey = *dedupeKey
	}
	event.Payload = payload
	if err := json.Unmarshal(outcomes, &event.Outcomes); err != nil {
		return fmt.Errorf("decode outcomes: %w", err)
	}
	return nil
}

// inboundEventPayload stores an absent payload as SQL NULL.
func inboundEventPayload(payload json.RawMessage) *string {
	if len(payload) == 0 {
		return nil
	}
	s := string(payload)
	return &s
}
