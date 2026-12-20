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

var (
	// ErrInboundEventNotFound means the scope holds no such event.
	ErrInboundEventNotFound = errors.New("event not found")
	// ErrInboundEventInFlight means another delivery of the same dedupe key is
	// being dispatched.
	ErrInboundEventInFlight = errors.New("event is being dispatched")
	// ErrEventSignatureUsed means a committed delivery carried the same signature.
	ErrEventSignatureUsed = errors.New("event signature was already used")
)

// ClaimEventSignature takes the replay claim of a verified signature for ttl.
//
// It must run in the transaction that stores the event: the claim then stands exactly when the event
// does, and a delivery whose request does not commit can be sent again (specs/event-signature). A
// committed claim gives ErrEventSignatureUsed. A delivery that overlaps the one holding the claim gets
// ErrInboundEventInFlight at once, because the other may still fail.
func (q *Queries) ClaimEventSignature(ctx context.Context, scope ProjectScope, key string, ttl time.Duration) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ClaimEventSignature")
	defer span.End()

	answer, err := q.acquireIdempotencyKey(ctx, scope, key, "", ttl)
	switch {
	case err != nil:
		return fmt.Errorf("claim event signature: %w", err)
	case answer.status == IdempotencyAcquired:
		return nil
	case answer.inFlight:
		return ErrInboundEventInFlight
	default:
		return ErrEventSignatureUsed
	}
}

// AcceptEvent stores event. When the source already holds an event with
// the same dedupe key received less than window ago, nothing is stored: event is
// replaced by the stored one and duplicate is true. The keys of events without a source
// are the project's own. An event without a dedupe key is always new. The environment of a sender that is bound to one is stored, so that no key of another
// environment reads the event back.
//
// It must run in the transaction that dispatches the event, which holds the key
// until it ends: a dispatch that rolls back leaves no event behind, and a
// delivery of the same key meanwhile gets ErrInboundEventInFlight. It is refused
// rather than made to wait, because the dispatch may need another connection and
// waiting deliveries could hold them all.
func (q *Queries) AcceptEvent(ctx context.Context, scope ProjectScope, event *domain.InboundEvent, window time.Duration) (duplicate bool, err error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.AcceptEvent")
	defer span.End()

	q, projectID, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return false, fmt.Errorf("accept event: %w", err)
	}
	if err := scope.Stamp(&event.ProjectID); err != nil {
		return false, fmt.Errorf("accept event: %w", err)
	}
	if event.ID == "" {
		event.ID = domain.NewIDString()
	}
	if event.DedupeKey != "" {
		var held bool
		if err := q.db.QueryRow(ctx,
			`SELECT pg_try_advisory_xact_lock(hashtextextended('event-dedupe:' || $1::text || ':' || $2::text || ':' || $3::text, 0))`,
			projectID, event.SourceID, event.DedupeKey).Scan(&held); err != nil {
			return false, fmt.Errorf("accept event: lock key: %w", err)
		}
		if !held {
			return false, ErrInboundEventInFlight
		}
		// A key whose window passed names a new event.
		if _, err := q.db.Exec(ctx, `
			UPDATE events SET dedupe_key = NULL
			WHERE project_id = $1 AND source_id IS NOT DISTINCT FROM NULLIF($2::text, '')::uuid AND dedupe_key = $3
			  AND received_at <= NOW() - ($4::bigint * INTERVAL '1 microsecond')`,
			projectID, event.SourceID, event.DedupeKey, window.Microseconds()); err != nil {
			return false, fmt.Errorf("accept event: release key: %w", err)
		}
	}

	newID := event.ID
	row := q.db.QueryRow(ctx, `
		INSERT INTO events AS e (id, project_id, source_id, dedupe_key, payload, environment_id)
		VALUES ($1, $2, NULLIF($3::text, '')::uuid, $4, $5::jsonb, NULLIF($6::text, '')::uuid)
		ON CONFLICT (project_id, source_id, dedupe_key) WHERE dedupe_key IS NOT NULL
		DO UPDATE SET dedupe_key = e.dedupe_key
		RETURNING `+inboundEventColumns,
		newID, projectID, event.SourceID, nilIfEmpty(event.DedupeKey), inboundEventPayload(event.Payload), callerEnvironment(ctx))
	if err := scanInboundEvent(row, event); err != nil {
		return false, fmt.Errorf("accept event: %w", err)
	}
	return event.ID != newID, nil
}

// SetEventOutcomes records what the targets did with an event.
func (q *Queries) SetEventOutcomes(ctx context.Context, scope ProjectScope, eventID string, outcomes []domain.InboundEventOutcome) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.SetEventOutcomes")
	defer span.End()

	q, projectID, _, err := q.forWrite(ctx, scope)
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

// SetEventSenders records what the senders of an event did not reach, in the transaction that accepted it.
func SetEventSenders(ctx context.Context, tx DBTX, scope ProjectScope, eventID string, senders *domain.EventSenders) error {
	encoded, err := json.Marshal(senders)
	if err != nil {
		return fmt.Errorf("set event senders: %w", err)
	}
	tag, err := tx.Exec(ctx, `UPDATE events SET senders = $3::jsonb WHERE project_id = $1 AND id = $2`,
		scope.ProjectID(), eventID, string(encoded))
	if err != nil {
		return fmt.Errorf("set event senders: %w", err)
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

	projectID, _, err := bindScope(scope)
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

const inboundEventColumns = `e.id, e.project_id, COALESCE(e.source_id::text, ''), e.dedupe_key, e.payload, e.outcomes, e.received_at, e.senders`

func scanInboundEvent(row pgx.Row, event *domain.InboundEvent) error {
	var dedupeKey *string
	var payload, outcomes, senders []byte
	if err := row.Scan(&event.ID, &event.ProjectID, &event.SourceID, &dedupeKey, &payload, &outcomes, &event.ReceivedAt, &senders); err != nil {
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
	event.Senders = nil
	if senders != nil {
		if err := json.Unmarshal(senders, &event.Senders); err != nil {
			return fmt.Errorf("decode senders: %w", err)
		}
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
