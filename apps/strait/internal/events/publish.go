// Package events is the transactional outbox: Publish records a change in the
// transaction that made it, and the Relay delivers committed changes to their
// consumers.
package events

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strings"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"

	"strait/internal/store"
)

// MaxPayloadBytes is the largest payload an event may carry. An event is a small
// snapshot of ids and states; a consumer reads anything larger by id.
const MaxPayloadBytes = 64 << 10

const traceparentHeader = "traceparent"

const maxAggregateIDLength = 512

var (
	// ErrNoTransaction reports a publish outside a transaction, where the event
	// could not commit or roll back with the change it announces.
	ErrNoTransaction = errors.New("events: publish needs a transaction")
	// ErrPayloadTooLarge reports a payload over MaxPayloadBytes.
	ErrPayloadTooLarge = errors.New("events: payload is too large")
	// ErrInvalidEvent reports a missing or malformed field.
	ErrInvalidEvent = errors.New("events: invalid event")
	// ErrForeignProject reports an event for a project other than the one the
	// transaction is scoped to.
	ErrForeignProject = errors.New("events: event belongs to another project")
)

var (
	topicPattern         = regexp.MustCompile(`^[a-z][a-z0-9_]*(\.[a-z][a-z0-9_]*)+$`)
	aggregateTypePattern = regexp.MustCompile(`^[a-z][a-z0-9_]*$`)
)

// Event is a change to announce.
//
// Payload is marshaled to JSON. It carries ids, states and times, never a run's
// input or output, a secret or a sealed value.
type Event struct {
	// ID identifies the event to consumers, which see it at least once and drop
	// repeats by it. Leave it empty for a new one; set a UUIDv7 to make a
	// repeated publish do nothing.
	ID            string
	ProjectID     string
	EnvironmentID string
	// Topic is dotted lower case, such as "run.state_changed".
	Topic string
	// AggregateType and AggregateID name what changed. Events of one aggregate
	// are delivered in the order of their sequence numbers; see Publish for what
	// that asks of producers.
	AggregateType string
	AggregateID   string
	Payload       any
}

// Publish records the events in tx, so they commit and roll back with the change
// they announce. Nothing is delivered before the commit. With no events it does
// nothing.
//
// Order per aggregate is the caller's to keep. An event takes its sequence number
// when it is inserted, not when it commits, so every producer of one aggregate
// must take a common lock before it publishes and hold it to the end of its
// transaction, as run producers do with the run's row in runs. Without one, a
// lower number can commit after a higher one was delivered, and consumers ignore
// it as stale.
//
// It checks every event before writing any.
func Publish(ctx context.Context, tx store.OutboxTx, events ...Event) error {
	if tx == nil {
		return ErrNoTransaction
	}
	if len(events) == 0 {
		return nil
	}
	rows, err := outboxRows(ctx, events)
	if err != nil {
		return err
	}
	scope, err := store.OutboxScope(ctx, tx)
	if err != nil {
		return fmt.Errorf("events: publish: %w", err)
	}
	if err := checkScope(scope, rows); err != nil {
		return err
	}
	if err := store.InsertOutboxEvents(ctx, tx, rows); err != nil {
		return fmt.Errorf("events: publish: %w", err)
	}
	return nil
}

// outboxRows validates the events and turns them into rows.
func outboxRows(ctx context.Context, events []Event) ([]store.OutboxEvent, error) {
	traceContext := traceparent(ctx)
	rows := make([]store.OutboxEvent, 0, len(events))
	for i := range events {
		row, err := outboxRow(events[i])
		if err != nil {
			return nil, err
		}
		row.TraceContext = traceContext
		rows = append(rows, row)
	}
	return rows, nil
}

func outboxRow(e Event) (store.OutboxEvent, error) {
	var row store.OutboxEvent
	if !topicPattern.MatchString(e.Topic) {
		return row, fmt.Errorf("%w: topic %q", ErrInvalidEvent, e.Topic)
	}
	if !aggregateTypePattern.MatchString(e.AggregateType) {
		return row, fmt.Errorf("%w: aggregate type %q", ErrInvalidEvent, e.AggregateType)
	}
	if e.AggregateID == "" || len(e.AggregateID) > maxAggregateIDLength || strings.ContainsRune(e.AggregateID, 0) {
		return row, fmt.Errorf("%w: aggregate id", ErrInvalidEvent)
	}
	projectID, err := uuid.Parse(e.ProjectID)
	if err != nil || projectID == uuid.Nil {
		return row, fmt.Errorf("%w: project id", ErrInvalidEvent)
	}
	environmentID, err := optionalUUID(e.EnvironmentID)
	if err != nil {
		return row, fmt.Errorf("%w: environment id", ErrInvalidEvent)
	}
	id, err := eventID(e.ID)
	if err != nil {
		return row, err
	}
	payload, err := json.Marshal(e.Payload)
	if err != nil {
		return row, fmt.Errorf("%w: payload: %w", ErrInvalidEvent, err)
	}
	if len(payload) > MaxPayloadBytes {
		return row, fmt.Errorf("%w: %d bytes, limit %d", ErrPayloadTooLarge, len(payload), MaxPayloadBytes)
	}
	return store.OutboxEvent{
		ID:            id,
		ProjectID:     projectID.String(),
		EnvironmentID: environmentID,
		Topic:         e.Topic,
		AggregateType: e.AggregateType,
		AggregateID:   e.AggregateID,
		Payload:       payload,
	}, nil
}

// optionalUUID returns raw in canonical form, or empty when raw is empty.
func optionalUUID(raw string) (string, error) {
	if raw == "" {
		return "", nil
	}
	parsed, err := uuid.Parse(raw)
	if err != nil {
		return "", err
	}
	return parsed.String(), nil
}

// eventID returns raw, or a new id when raw is empty. The outbox is partitioned
// by the time inside the id, so only a version 7 UUID is accepted.
func eventID(raw string) (string, error) {
	if raw == "" {
		id, err := uuid.NewV7()
		if err != nil {
			return "", fmt.Errorf("events: generate event id: %w", err)
		}
		return id.String(), nil
	}
	id, err := uuid.Parse(raw)
	if err != nil || id.Version() != 7 {
		return "", fmt.Errorf("%w: id is not a UUIDv7", ErrInvalidEvent)
	}
	return id.String(), nil
}

// checkScope refuses an event for a project other than the transaction's. An
// unscoped transaction is server code acting across projects.
func checkScope(scope string, rows []store.OutboxEvent) error {
	if scope == "" {
		return nil
	}
	for i := range rows {
		if !strings.EqualFold(rows[i].ProjectID, scope) {
			return ErrForeignProject
		}
	}
	return nil
}

// traceparentCarrier holds the single header TraceContext writes, without the
// map propagation.MapCarrier allocates on every publish.
type traceparentCarrier struct{ value string }

func (c *traceparentCarrier) Get(key string) string {
	if key == traceparentHeader {
		return c.value
	}
	return ""
}

func (c *traceparentCarrier) Set(key, value string) {
	if key == traceparentHeader {
		c.value = value
	}
}

func (c *traceparentCarrier) Keys() []string { return []string{traceparentHeader} }

// traceparent returns the W3C trace context of ctx, or "".
func traceparent(ctx context.Context) string {
	if !trace.SpanContextFromContext(ctx).IsValid() {
		return ""
	}
	var carrier traceparentCarrier
	propagation.TraceContext{}.Inject(ctx, &carrier)
	return carrier.value
}
