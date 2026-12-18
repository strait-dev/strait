package logdrain

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

// The bytes of a line are the contract: the event's fields go after the ones there were.
func TestDrainLineNamesItsEvent(t *testing.T) {
	t.Parallel()
	eventID := uuid.Must(uuid.NewV7()).String()
	line := domain.RunEvent{
		ID: "line-1", RunID: "run-1", Type: domain.EventLog, Level: "info", Message: "hello", Data: json.RawMessage(`{"n":1}`),
		CreatedAt: time.Date(2026, 3, 4, 5, 6, 7, 0, time.UTC),
	}
	const before = `{"id":"line-1","run_id":"run-1","type":"log","level":"info","message":"hello","data":{"n":1},"created_at":"2026-03-04T05:06:07Z"`

	for name, tc := range map[string]struct {
		item domain.LogDrainEvent
		want string
	}{
		"EVT-121 a line carries the id, number and version of its event": {
			item: domain.LogDrainEvent{Event: line, EventID: eventID, EventSeq: 42, EventVersion: 1},
			want: `[` + before + `,"event_id":"` + domain.PublicEventID(eventID) + `","seq":42,"version":1}]`,
		},
		"EVT-121 a run fed before the upgrade has no id and no number": {
			item: domain.LogDrainEvent{Event: line, EventVersion: 1},
			want: `[` + before + `,"version":1}]`,
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			bodies := make(chan string, 1)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				body, err := io.ReadAll(r.Body)
				if err != nil {
					w.WriteHeader(http.StatusBadGateway)
					return
				}
				bodies <- string(body)
			}))
			t.Cleanup(server.Close)

			err := newTestService().DrainBatch(context.Background(), &domain.LogDrain{ID: "d", EndpointURL: server.URL}, []domain.LogDrainEvent{tc.item})

			require.NoError(t, err)
			assert.Equal(t, tc.want, <-bodies)
		})
	}
}
