package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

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
	subs := out.Body
	require.Len(t, subs, 1)
	assert.Equal(t, "https://hooks.example.com", subs[0].WebhookURL)
}

func TestEventTriggerResponseRedactsNotifyURL(t *testing.T) {
	t.Parallel()
	ms := &APIStoreMock{
		GetEventTriggerByEventKeyForProjectFunc: func(_ context.Context, key, projectID string) (*domain.EventTrigger, error) {
			return &domain.EventTrigger{
				ID: "evt-1", EventKey: key, ProjectID: projectID, SourceType: "external",
				Status:    domain.EventTriggerStatusWaiting,
				NotifyURL: "https://notify.example.com/hook?api_key=secret",
			}, nil
		},
	}
	srv := newEventTriggersTestServer(t, ms, nil)
	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/v1/events/my-event", nil)
	req.Header.Set("X-Internal-Secret", "test-secret-value")
	req.Header.Set("X-Project-Id", "proj-1")
	rr := httptest.NewRecorder()

	srv.ServeHTTP(rr, req)

	require.Equal(t, http.StatusOK, rr.Code)
	var trigger domain.EventTrigger
	require.NoError(t, json.NewDecoder(rr.Body).Decode(&trigger))
	assert.Equal(t, "https://notify.example.com", trigger.NotifyURL)
}

func TestWorkflowVersionStepsResponseRedactsNotifyURL(t *testing.T) {
	t.Parallel()
	ms := &APIStoreMock{
		GetWorkflowFunc: func(_ context.Context, id string) (*domain.Workflow, error) {
			return &domain.Workflow{ID: id, ProjectID: "proj-1"}, nil
		},
		GetWorkflowVersionByVersionIDFunc: func(_ context.Context, _, _ string) (*domain.WorkflowVersion, error) {
			return &domain.WorkflowVersion{ID: "v1", Version: 1}, nil
		},
		ListStepsByWorkflowVersionFunc: func(_ context.Context, _ string, _ int) ([]domain.WorkflowStep, error) {
			return []domain.WorkflowStep{{
				StepRef: "wait", StepType: domain.WorkflowStepTypeWaitForEvent,
				EventNotifyURL: "https://steps.example.com/hook?token=secret",
			}}, nil
		},
	}
	srv := newWorkflowTestServer(t, ms, &mockQueue{}, nil, nil)
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedRequest(http.MethodGet, "/v1/workflows/wf-1/versions/v1/steps", ""))

	require.Equal(t, http.StatusOK, w.Code)
	var steps []domain.WorkflowStep
	require.NoError(t, json.NewDecoder(w.Body).Decode(&steps))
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
	body := `{"target_type":"job","target_id":"job-1","filter_expr":{"matches":"paid"}}`
	w := httptest.NewRecorder()

	srv.ServeHTTP(w, authedProjectRequest(http.MethodPost, "/v1/event-sources/src-1/subscribe", body, "proj-1"))

	assert.Equal(t, http.StatusBadRequest, w.Code)
	assert.False(t, called)
}
