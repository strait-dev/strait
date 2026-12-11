package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"strait/internal/domain"
	"strait/internal/pubsub"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// controlText holds bytes a Go string literal and a JSON string escape differently.
const controlText = "nul\x00 bell\a vtab\v esc\x1b del\x7f"

// A payload published to a stream is JSON whatever bytes the caller sent. A
// trigger status that does not parse is dropped by its own stream, which then
// never closes.
func TestStreamPayloadsAreValidJSON(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, 6, 7, 12, 0, 0, 0, time.UTC)
	tests := map[string]struct {
		marshal func() ([]byte, error)
		fields  []string
	}{
		"stream chunk": {
			marshal: func() ([]byte, error) { return marshalSDKStreamChunkPayload(controlText, controlText, false, now) },
			fields:  []string{"chunk", "stream_id"},
		},
		"run event": {
			marshal: func() ([]byte, error) {
				return marshalSDKRunEventPayload(domain.EventLog, "run-1", controlText, controlText, nil, now)
			},
			fields: []string{"level", "message"},
		},
		"progress data": {
			marshal: func() ([]byte, error) { return marshalSDKProgressData(1, controlText, 0) },
			fields:  []string{"step"},
		},
		"progress event": {
			marshal: func() ([]byte, error) {
				return marshalSDKProgressEventPayload("run-1", controlText, 1, "step", 0, now)
			},
			fields: []string{"message"},
		},
		"trigger status": {
			marshal: func() ([]byte, error) {
				return marshalTriggerStatusChangePayload(&domain.EventTrigger{
					ID: "trigger-1", ProjectID: "proj-1", EventKey: controlText, Error: controlText,
				}, now)
			},
			fields: []string{"event_key", "error"},
		},
	}
	for name, tt := range tests {
		t.Run("REST-350 "+name, func(t *testing.T) {
			t.Parallel()

			payload, err := tt.marshal()
			require.NoError(t, err)

			var got map[string]any
			require.NoError(t, json.Unmarshal(payload, &got), "payload %q", payload)
			for _, field := range tt.fields {
				assert.Equal(t, controlText, got[field], "field %s", field)
			}
		})
	}
}

// A message with line breaks stays one SSE event: each of its lines is a data
// line, so no line of it is read as a field or an event of its own.
func TestRunStreamsFrameMultiLineMessages(t *testing.T) {
	t.Parallel()

	const message = "{\n  \"a\": 1\n}\r\n\r\nevent: injected\rdata: forged"
	const want = "{\n  \"a\": 1\n}\n\nevent: injected\ndata: forged"

	for _, tt := range []struct{ name, path, event string }{
		{name: "run stream", path: "/v1/runs/run-1/stream"},
		{name: "log stream", path: "/v1/runs/run-1/stream/logs", event: "log"},
		{name: "chunk stream", path: "/v1/runs/run-1/stream/chunks"},
	} {
		t.Run("REST-351 "+tt.name, func(t *testing.T) {
			t.Parallel()

			ms := &APIStoreMock{
				GetRunFunc: func(_ context.Context, id string) (*domain.JobRun, error) {
					return &domain.JobRun{ID: id, ProjectID: "proj-1", Status: domain.RunStateRunning, Attempt: 1}, nil
				},
			}
			messages := make(chan []byte, 1)
			messages <- []byte(message)
			close(messages)
			pub := &mockPublisher{subscribeFn: func(context.Context, string) (*pubsub.Subscription, error) {
				return pubsub.NewSubscription(messages, func() {}), nil
			}}
			srv := newTestServer(t, ms, &mockQueue{}, pub)

			w := httptest.NewRecorder()
			srv.ServeHTTP(w, authedProjectRequest(http.MethodGet, tt.path, "", "proj-1"))

			require.Equal(t, http.StatusOK, w.Code, w.Body.String())
			events := parseSSE(w.Body.String())
			require.Len(t, events, 1, "body %q", w.Body.String())
			assert.Equal(t, tt.event, events[0].name)
			assert.Equal(t, want, events[0].data)
		})
	}
}

type sseEvent struct{ name, data string }

// parseSSE reads a body the way an EventSource does, for the fields used here.
func parseSSE(body string) []sseEvent {
	body = strings.ReplaceAll(strings.ReplaceAll(body, "\r\n", "\n"), "\r", "\n")
	var events []sseEvent
	var name string
	data := make([]string, 0, 1)
	for line := range strings.SplitSeq(body, "\n") {
		field, value, _ := strings.Cut(line, ":")
		value = strings.TrimPrefix(value, " ")
		switch {
		case line == "":
			if len(data) > 0 {
				events = append(events, sseEvent{name: name, data: strings.Join(data, "\n")})
			}
			name, data = "", data[:0]
		case field == "event":
			name = value
		case field == "data":
			data = append(data, value)
		}
	}
	return events
}
