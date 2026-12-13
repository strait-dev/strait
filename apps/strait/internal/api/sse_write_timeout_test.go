package api

import (
	"bufio"
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/pubsub"
)

// sseServerWriteTimeout stands in for the API server's http.Server.WriteTimeout.
const sseServerWriteTimeout = 250 * time.Millisecond

// TestEVT258_SSEStreamOutlivesServerWriteTimeout holds every SSE route open past
// the server write timeout and then publishes. The event must still arrive: the
// stream bounds each write, not the whole response.
func TestEVT258_SSEStreamOutlivesServerWriteTimeout(t *testing.T) {
	t.Parallel()

	store := &APIStoreMock{
		GetRunFunc: func(_ context.Context, id string) (*domain.JobRun, error) {
			return &domain.JobRun{ID: id, JobID: "job-1", ProjectID: "proj-1", Status: domain.RunStateRunning, Attempt: 1}, nil
		},
		GetEventTriggerByEventKeyForProjectFunc: func(context.Context, string, string) (*domain.EventTrigger, error) {
			return &domain.EventTrigger{ID: "evt-1", ProjectID: "proj-1", EventKey: "key-1", Status: domain.EventTriggerStatusWaiting}, nil
		},
	}

	routes := map[string]struct {
		path    string
		message string
	}{
		"run status":    {path: "/v1/runs/run-1/stream", message: `{"marker":"late"}`},
		"run logs":      {path: "/v1/runs/run-1/stream/logs", message: `{"marker":"late"}`},
		"run chunks":    {path: "/v1/runs/run-1/stream/chunks", message: `{"marker":"late"}`},
		"activity":      {path: "/v1/projects/proj-1/activity/stream", message: `{"marker":"late"}`},
		"event trigger": {path: "/v1/events/key-1/stream", message: `{"id":"evt-1","project_id":"proj-1","status":"waiting","marker":"late"}`},
	}

	for name, route := range routes {
		t.Run("EVT-258 "+name, func(t *testing.T) {
			t.Parallel()

			feed := make(chan []byte, 8)
			publisher := &mockPublisher{
				subscribeFn: func(context.Context, string) (*pubsub.Subscription, error) {
					return pubsub.NewSubscription(feed, func() {}), nil
				},
			}
			server := httptest.NewUnstartedServer(newTestServer(t, store, &mockQueue{}, publisher))
			server.Config.WriteTimeout = sseServerWriteTimeout
			server.Start()
			t.Cleanup(server.Close)

			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			request, err := http.NewRequestWithContext(ctx, http.MethodGet, server.URL+route.path, http.NoBody)
			require.NoError(t, err)
			request.Header.Set("X-Internal-Secret", "test-secret-value")
			request.Header.Set("X-Project-Id", "proj-1")
			response, err := server.Client().Do(request)
			require.NoError(t, err)
			defer func() { _ = response.Body.Close() }()
			require.Equal(t, http.StatusOK, response.StatusCode)

			time.Sleep(2 * sseServerWriteTimeout)
			feed <- []byte(route.message)

			reader := bufio.NewReader(response.Body)
			for {
				line, err := reader.ReadString('\n')
				require.NoError(t, err, "stream ended before the event published after the write timeout")
				if strings.Contains(line, `"marker":"late"`) {
					assert.True(t, strings.HasPrefix(line, "data: "))
					return
				}
			}
		})
	}
}
