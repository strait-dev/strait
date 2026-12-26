package rest

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

func TestWebhookSubscriptionResponseRedactsEndpointURL(t *testing.T) {
	t.Parallel()
	srv := newTestServerWithEncryptor(t, &APIStoreMock{
		ListWebhookSubscriptionsFunc: func(_ context.Context, projectID string) ([]domain.WebhookSubscription, error) {
			return []domain.WebhookSubscription{{
				ID: "sub-1", ProjectID: projectID,
				WebhookURL: "https://hooks.example.com/private/path?token=secret#frag",
				EventTypes: []string{"run.completed"}, Active: true,
			}}, nil
		},
	}, &mockQueue{}, &mockEncryptor{})
	ctx := context.WithValue(context.Background(), ctxProjectIDKey, "proj-1")

	out, err := srv.handleListWebhookSubscriptions(ctx, &ListWebhookSubscriptionsInput{})
	require.NoError(t, err)
	subs := out.Body.Data
	require.Len(t, subs, 1)
	assert.Equal(t, "https://hooks.example.com", subs[0].WebhookURL)
}

func TestEventTriggerResponseRedactsNotifyURL(t *testing.T) {
	t.Parallel()
	ms := &APIStoreMock{
		ListEventTriggersByProjectFunc: waitsOfProject(func(_ context.Context, projectID string) (*domain.EventTrigger, error) {
			return &domain.EventTrigger{
				ID: "evt-1", EventKey: "my-event", ProjectID: projectID, SourceType: "external",
				Status:    domain.EventTriggerStatusWaiting,
				NotifyURL: "https://notify.example.com/hook?api_key=secret",
			}, nil
		}),
	}
	srv := newEventTriggersTestServer(t, ms, nil)
	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/v2/waits/evt-1", nil)
	req.Header.Set("X-Internal-Secret", "test-secret-value")
	req.Header.Set("X-Project-Id", "proj-1")
	rr := httptest.NewRecorder()

	srv.ServeHTTP(rr, req)

	require.Equal(t, http.StatusOK, rr.Code)
	var trigger domain.EventTrigger
	require.NoError(t, json.NewDecoder(rr.Body).Decode(&trigger))
	assert.Equal(t, "https://notify.example.com", trigger.NotifyURL)
}

func TestJobResponseRedactsOutboundURLs(t *testing.T) {
	t.Parallel()
	ms := &APIStoreMock{
		GetJobFunc: func(_ context.Context, id string) (*domain.Job, error) {
			return &domain.Job{
				ID:                  id,
				ProjectID:           "proj-1",
				EndpointURL:         "https://endpoint.example.com/private/run?api_key=secret",
				FallbackEndpointURL: "https://fallback.example.com/private/run?token=secret",
				WebhookURL:          "https://webhook.example.com/private/hook?token=secret",
			}, nil
		},
	}
	srv := newTestServer(t, ms, &mockQueue{}, nil)
	out, err := srv.handleGetJob(context.Background(), &GetJobInput{JobID: "job-1"})
	require.NoError(t, err)
	require.NotNil(t, out.Body)
	assert.Equal(t, "https://endpoint.example.com", out.Body.EndpointURL)
	assert.Equal(t, "https://fallback.example.com", out.Body.FallbackEndpointURL)
	assert.Equal(t, "https://webhook.example.com", out.Body.WebhookURL)
}

func TestJobVersionResponsesRedactOutboundURLs(t *testing.T) {
	t.Parallel()
	version := &domain.JobVersion{
		ID:                  "version-1",
		EndpointURL:         "https://endpoint.example.com/private/run?api_key=secret",
		FallbackEndpointURL: "https://fallback.example.com/private/run?token=secret",
		WebhookURL:          "https://webhook.example.com/private/hook?token=secret",
	}
	redacted := redactedJobVersion(version)
	require.NotNil(t, redacted)
	assert.Equal(t, "https://endpoint.example.com", redacted.EndpointURL)
	assert.Equal(t, "https://fallback.example.com", redacted.FallbackEndpointURL)
	assert.Equal(t, "https://webhook.example.com", redacted.WebhookURL)
	assert.Contains(t, version.EndpointURL, "api_key=secret")
}

func TestAPIKeyListRedactsRotationWebhookURL(t *testing.T) {
	t.Parallel()
	keys := []domain.APIKey{{
		ID:                 "key-1",
		RotationWebhookURL: "https://hooks.example.com/rotate?token=secret",
	}}
	redacted := redactedAPIKeys(keys)
	require.Len(t, redacted, 1)
	assert.Equal(t, "https://hooks.example.com", redacted[0].RotationWebhookURL)
	assert.Contains(t, keys[0].RotationWebhookURL, "token=secret")
}

func TestEventTriggerStreamRedactsNotifyURL(t *testing.T) {
	t.Parallel()
	trigger := &domain.EventTrigger{
		ID: "evt-1", ProjectID: "proj-1", Status: domain.EventTriggerStatusReceived,
		NotifyURL: "https://notify.example.com/hook?api_key=secret",
	}

	rr := httptest.NewRecorder()
	response := sseResponse{w: rr, control: http.NewResponseController(rr), timeout: time.Second}
	require.NoError(t, sendTriggerState(response, trigger))
	assert.NotContains(t, rr.Body.String(), "api_key=secret")
	assert.Contains(t, rr.Body.String(), "https://notify.example.com")

	terminal := httptest.NewRecorder()
	(&Server{}).writeTerminalTriggerSSE(terminal, trigger)
	assert.NotContains(t, terminal.Body.String(), "api_key=secret")
	assert.Contains(t, terminal.Body.String(), "https://notify.example.com")
}

func TestPipelineVersionStepsResponseRedactsNotifyURL(t *testing.T) {
	t.Parallel()
	ms := &APIStoreMock{
		GetPipelineFunc: func(_ context.Context, id string) (*domain.Pipeline, error) {
			return &domain.Pipeline{ID: id, ProjectID: "proj-1"}, nil
		},
		GetPipelineVersionByVersionIDFunc: func(_ context.Context, _, _ string) (*domain.PipelineVersion, error) {
			return &domain.PipelineVersion{ID: "v1", Version: 1}, nil
		},
		ListStepsByPipelineVersionFunc: func(_ context.Context, _ string, _ int) ([]domain.PipelineStep, error) {
			return []domain.PipelineStep{{
				StepRef: "wait", StepType: domain.PipelineStepTypeWaitForEvent,
				EventNotifyURL: "https://steps.example.com/hook?token=secret",
			}}, nil
		},
	}
	srv := newPipelineTestServer(t, ms, &mockQueue{}, nil, nil)
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedRequest(http.MethodGet, "/v2/pipelines/wf-1/versions/v1", ""))

	require.Equal(t, http.StatusOK, w.Code)
	var version PipelineVersionDetail
	require.NoError(t, json.NewDecoder(w.Body).Decode(&version))
	steps := version.Steps
	require.Len(t, steps, 1)
	assert.Equal(t, "https://steps.example.com", steps[0].EventNotifyURL)
}

func TestEventSubscriptionRejectsInvalidFilterExpr(t *testing.T) {
	t.Parallel()
	called := false
	srv := newTestServer(t, &APIStoreMock{
		CreateEventSubscriptionFunc: func(context.Context, *domain.EventSubscription) error {
			called = true
			return nil
		},
	}, &mockQueue{}, nil)
	body := `{"event_source_id":"src-1","target":{"kind":"job","id":"job-1"},"filter":{"matches":"paid"}}`
	w := httptest.NewRecorder()

	srv.ServeHTTP(w, authedProjectRequest(http.MethodPost, "/v2/event-triggers", body, "proj-1"))

	assert.Equal(t, http.StatusBadRequest, w.Code)
	assert.False(t, called)
}
