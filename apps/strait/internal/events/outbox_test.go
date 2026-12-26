package events

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/trace"

	"strait/internal/store"
	"strait/internal/testutil"
)

// outboxUntouchedTx panics on any use, so a test that holds one proves Publish
// returned before it reached the database.
type outboxUntouchedTx struct{ store.OutboxTx }

func outboxTestEvent() Event {
	return Event{
		ProjectID:     testutil.ID("outbox-project"),
		Topic:         topicRunStateChanged,
		AggregateType: "run",
		AggregateID:   testutil.ID("outbox-run"),
		Payload:       map[string]string{"state": "completed"},
	}
}

func TestPublishNeedsATransaction(t *testing.T) {
	t.Parallel()

	t.Run("EVT-015 publish outside a transaction is refused", func(t *testing.T) {
		t.Parallel()
		require.ErrorIs(t, Publish(context.Background(), nil, outboxTestEvent()), ErrNoTransaction)
	})
	t.Run("EVT-006 an empty list writes nothing", func(t *testing.T) {
		t.Parallel()
		require.NoError(t, Publish(context.Background(), outboxUntouchedTx{}))
	})
}

func TestPublishPayloadLimit(t *testing.T) {
	t.Parallel()

	// A JSON string adds two quotes to its content.
	tests := []struct {
		name    string
		size    int
		wantErr error
	}{
		{name: "EVT-007 one byte under the cap", size: MaxPayloadBytes - 1},
		{name: "EVT-008 exactly at the cap", size: MaxPayloadBytes},
		{name: "EVT-009 one byte over the cap", size: MaxPayloadBytes + 1, wantErr: ErrPayloadTooLarge},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			event := outboxTestEvent()
			event.Payload = strings.Repeat("a", tc.size-2)

			row, err := outboxRow(event)
			if tc.wantErr != nil {
				require.ErrorIs(t, err, tc.wantErr)
				require.ErrorIs(t, Publish(context.Background(), outboxUntouchedTx{}, event), tc.wantErr)
				return
			}
			require.NoError(t, err)
			assert.Len(t, row.Payload, tc.size)
		})
	}
}

func TestPublishRejectsMalformedEventsBeforeTheInsert(t *testing.T) {
	t.Parallel()

	tests := map[string]func(*Event){
		"empty topic":              func(e *Event) { e.Topic = "" },
		"topic without a dot":      func(e *Event) { e.Topic = "run" },
		"upper case topic":         func(e *Event) { e.Topic = "Run.Created" },
		"topic with a space":       func(e *Event) { e.Topic = "run. created" },
		"empty aggregate type":     func(e *Event) { e.AggregateType = "" },
		"empty aggregate id":       func(e *Event) { e.AggregateID = "" },
		"oversized aggregate id":   func(e *Event) { e.AggregateID = strings.Repeat("a", maxAggregateIDLength+1) },
		"aggregate id with NUL":    func(e *Event) { e.AggregateID = "a\x00b" },
		"empty project":            func(e *Event) { e.ProjectID = "" },
		"nil project":              func(e *Event) { e.ProjectID = uuid.Nil.String() },
		"malformed project":        func(e *Event) { e.ProjectID = "proj-1" },
		"malformed environment":    func(e *Event) { e.EnvironmentID = "env-1" },
		"random id":                func(e *Event) { e.ID = uuid.NewString() },
		"unmarshalable payload":    func(e *Event) { e.Payload = func() {} },
		"invalid raw JSON payload": func(e *Event) { e.Payload = json.RawMessage(`{`) },
	}
	for name, mutate := range tests {
		t.Run("EVT-010 "+name, func(t *testing.T) {
			t.Parallel()
			bad := outboxTestEvent()
			mutate(&bad)
			// The valid event first: every event is checked before any is written.
			err := Publish(context.Background(), outboxUntouchedTx{}, outboxTestEvent(), bad)
			require.ErrorIs(t, err, ErrInvalidEvent)
		})
	}
}

func TestPublishEventID(t *testing.T) {
	t.Parallel()

	t.Run("EVT-004 a caller id is kept", func(t *testing.T) {
		t.Parallel()
		event := outboxTestEvent()
		event.ID = uuid.Must(uuid.NewV7()).String()
		row, err := outboxRow(event)
		require.NoError(t, err)
		assert.Equal(t, event.ID, row.ID)
	})
	t.Run("EVT-005 new ids are distinct", func(t *testing.T) {
		t.Parallel()
		rows, err := outboxRows(context.Background(), []Event{outboxTestEvent(), outboxTestEvent()})
		require.NoError(t, err)
		require.Len(t, rows, 2)
		assert.NotEqual(t, rows[0].ID, rows[1].ID)
	})
}

func TestPublishTraceContext(t *testing.T) {
	t.Parallel()

	t.Run("EVT-012 the publisher span is recorded as a traceparent", func(t *testing.T) {
		t.Parallel()
		span := trace.NewSpanContext(trace.SpanContextConfig{
			TraceID:    trace.TraceID{1, 2, 3},
			SpanID:     trace.SpanID{4, 5, 6},
			TraceFlags: trace.FlagsSampled,
		})
		rows, err := outboxRows(trace.ContextWithSpanContext(context.Background(), span), []Event{outboxTestEvent()})
		require.NoError(t, err)
		assert.Equal(t, "00-"+span.TraceID().String()+"-"+span.SpanID().String()+"-01", rows[0].TraceContext)
	})
	t.Run("EVT-012 no span records nothing", func(t *testing.T) {
		t.Parallel()
		rows, err := outboxRows(context.Background(), []Event{outboxTestEvent()})
		require.NoError(t, err)
		assert.Empty(t, rows[0].TraceContext)
	})
}

//nolint:paralleltest,tparallel // the subtests share one fixture and run in order
func TestPublishScope(t *testing.T) {
	t.Parallel()

	projectA := testutil.ID("outbox-scope-a")
	projectB := testutil.ID("outbox-scope-b")
	rows := []store.OutboxEvent{{ProjectID: projectA}}

	t.Run("EVT-014 another project's event is refused", func(t *testing.T) {
		require.ErrorIs(t, checkScope(projectB, rows), ErrForeignProject)
	})
	t.Run("EVT-013 the scope's own event is accepted", func(t *testing.T) {
		require.NoError(t, checkScope(strings.ToUpper(projectA), rows))
	})
	t.Run("EVT-013 an unscoped transaction is server code", func(t *testing.T) {
		require.NoError(t, checkScope("", rows))
	})
}

func FuzzPublishValidation(f *testing.F) {
	f.Add("run.created", "run", "abc", `{"a":1}`)
	f.Add("", "", "", ``)
	f.Add("run..created", "Run", "a\x00", `[`)

	f.Fuzz(func(t *testing.T, topic, aggregateType, aggregateID, payload string) {
		event := outboxTestEvent()
		event.Topic, event.AggregateType, event.AggregateID = topic, aggregateType, aggregateID
		event.Payload = json.RawMessage(payload)

		row, err := outboxRow(event)
		if err != nil {
			return
		}
		assert.True(t, topicPattern.MatchString(row.Topic), "EVT-010 accepted topic %q", row.Topic)
		assert.NotEmpty(t, row.AggregateID)
		assert.NotContains(t, row.AggregateID, "\x00")
		assert.LessOrEqual(t, len(row.Payload), MaxPayloadBytes)
		assert.True(t, json.Valid(row.Payload))
	})
}
