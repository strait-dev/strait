package rest

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/pubsub"
)

// The run's channel is named by the run alone, so a status naming another project
// is not part of this run's stream.
func TestRunStreamKeepsToTheRunsProject(t *testing.T) {
	t.Parallel()

	t.Run("EVT-205 a status of another project is dropped from the run stream", func(t *testing.T) {
		t.Parallel()

		ms := &APIStoreMock{
			GetRunFunc: func(_ context.Context, id string) (*domain.JobRun, error) {
				return &domain.JobRun{ID: id, ProjectID: "proj-1", Status: domain.RunStateRunning, Attempt: 1}, nil
			},
		}
		messages := make(chan []byte, 4)
		messages <- []byte(`{"type":"status_change","run_id":"run-1","project_id":"proj-1","to":"completed"}`)
		messages <- []byte(`{"type":"status_change","run_id":"run-1","project_id":"proj-2","to":"failed","error":"theirs"}`)
		messages <- []byte(`{"type":"log","run_id":"run-1","message":"no project named"}`)
		close(messages)
		pub := &mockPublisher{subscribeFn: func(_ context.Context, channel string) (*pubsub.Subscription, error) {
			assert.Equal(t, domain.RunStreamChannel("run-1"), channel)
			return pubsub.NewSubscription(messages, func() {}), nil
		}}
		srv := newTestServer(t, ms, &mockQueue{}, pub)

		w := httptest.NewRecorder()
		req := authedProjectRequest(http.MethodGet, "/v2/runs/run-1/stream", "", "proj-1")
		req.Header.Set("Accept", "text/event-stream")
		srv.ServeHTTP(w, req)

		require.Equal(t, http.StatusOK, w.Code)
		body := w.Body.String()
		assert.Contains(t, body, `"to":"completed"`)
		assert.Contains(t, body, "no project named")
		assert.NotContains(t, body, "proj-2")
		assert.NotContains(t, body, "theirs")
	})
}
