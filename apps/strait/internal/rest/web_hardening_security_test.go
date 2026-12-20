package rest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/config"
	"strait/internal/domain"
	"strait/internal/insights"
)

func TestMiddleware_ChunkedBodyWithoutContentTypeIsRejected(t *testing.T) {
	t.Parallel()
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v2/jobs", strings.NewReader(`{"name":"x"}`))
	req.ContentLength = -1
	req.Header.Del("Content-Type")
	assert.True(t, lacksJSONContentType(req))

	req.Header.Set("Content-Type", "application/json")
	assert.False(t, lacksJSONContentType(req))

	bodyless := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v2/jobs", http.NoBody)
	assert.False(t, lacksJSONContentType(bodyless))
}

func TestMiddleware_BoundedLogStrings(t *testing.T) {
	t.Parallel()
	assert.Equal(t, "short", boundedLogString("short", 10))
	assert.Equal(t, "abcde...", boundedLogString("abcdefghij", 5))
}

func TestSentryTagsNormalizeMethodAndUnmatchedRoute_ACC137(t *testing.T) {
	t.Parallel()
	req := httptest.NewRequestWithContext(t.Context(), "EVIL", "/attacker/"+strings.Repeat("x", 100), http.NoBody)
	tags := sentryHTTPContextTags(req, sentryHTTPMetadata{})
	assert.Equal(t, otherMethod, tags["method"])
	assert.Equal(t, unmatchedRoute, tags["route"])
}

func TestAnomalyConfigErrorsDistinguishValidationFromStore(t *testing.T) {
	t.Parallel()
	put := func(t *testing.T, setErr error) *httptest.ResponseRecorder {
		t.Helper()
		srv := newUsageTestServerFull(t, usageTestServerOpts{anomalySvc: &mockAnomalyService{setErr: setErr}})
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedRequest(http.MethodPatch, "/v2/organizations/org-1/anomaly-settings", `{"warning_threshold":3,"critical_threshold":10}`))
		return w
	}

	invalid := put(t, fmt.Errorf("%w: warning_threshold must be greater than 1.0", insights.ErrAnomalyConfigInvalid))
	assert.Equal(t, http.StatusBadRequest, invalid.Code)
	assert.Contains(t, invalid.Body.String(), "warning_threshold")
	assert.NotContains(t, invalid.Body.String(), "invalid anomaly config:")

	broken := put(t, errors.New("SQLSTATE 08006 connection lost"))
	assert.Equal(t, http.StatusInternalServerError, broken.Code)
	assert.NotContains(t, broken.Body.String(), "SQLSTATE")
}

func TestEventSourceUpdateValidatesCombinedSignatureConfig(t *testing.T) {
	t.Parallel()
	updated := false
	ms := &APIStoreMock{
		GetEventSourceFunc: func(_ context.Context, id, projectID string) (*domain.EventSource, error) {
			return &domain.EventSource{
				ID: id, ProjectID: projectID, Name: "signed", Enabled: true,
				SignatureHeader: "X-Sig", SignatureAlgorithm: "hmac-sha256",
				SignatureSecretEnc: []byte("encrypted-secret"),
			}, nil
		},
		UpdateEventSourceFunc: func(context.Context, string, string, map[string]any) error {
			updated = true
			return nil
		},
	}
	srv := newTestServerWithEncryptor(t, ms, &mockQueue{}, &mockEncryptor{})
	ctx := context.WithValue(context.Background(), ctxProjectIDKey, "proj-1")
	empty := ""
	_, err := srv.handleUpdateEventSource(ctx, &UpdateEventSourceInput{
		SourceID: "src-1",
		Body:     UpdateEventSourceRequest{SignatureHeader: &empty},
	})
	require.True(t, isHumaStatusError(err, http.StatusBadRequest), "got %v", err)
	assert.False(t, updated)

	longName := strings.Repeat("a", 256)
	_, err = srv.handleUpdateEventSource(ctx, &UpdateEventSourceInput{
		SourceID: "src-1",
		Body:     UpdateEventSourceRequest{Name: &longName},
	})
	require.True(t, isHumaStatusError(err, http.StatusUnprocessableEntity), "got %v", err)
	assert.False(t, updated)
}

func TestHandleSendEventRejectsOversizedPayload(t *testing.T) {
	t.Parallel()
	srv := newTestServer(t, &APIStoreMock{}, &mockQueue{}, nil)
	payload := json.RawMessage(`"` + strings.Repeat("x", maxPayloadSize) + `"`)
	_, err := srv.handleSendEvents(context.Background(), &SendEventsInput{
		Body: SendEventsRequest{Key: "evt.test", Payload: payload},
	})
	require.True(t, isHumaStatusError(err, http.StatusBadRequest), "got %v", err)
}

func TestWebhookRequireTLSCoversNotificationWorkflowAndSDKDestinations(t *testing.T) {
	t.Parallel()

	t.Run("notification channel", func(t *testing.T) {
		t.Parallel()
		created := false
		ms := &APIStoreMock{
			CreateNotificationChannelFunc: func(context.Context, *domain.NotificationChannel) error {
				created = true
				return nil
			},
		}
		srv := newTestServer(t, ms, &mockQueue{}, nil)
		srv.config.WebhookRequireTLS = true
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedProjectRequest(http.MethodPost, "/v2/notification-channels",
			`{"channel_type":"webhook","name":"n","config":{"url":"http://example.com/hook"}}`, "proj-1"))
		assert.Equal(t, http.StatusBadRequest, w.Code, w.Body.String())
		assert.False(t, created)
	})

	t.Run("pipeline event notify URL", func(t *testing.T) {
		t.Parallel()
		srv := &Server{config: &config.Config{WebhookRequireTLS: true}}
		err := srv.validatePipelineSteps(context.Background(), []pipelineStepRequest{{
			StepRef: "wait", StepType: domain.PipelineStepTypeWaitForEvent,
			EventKey: "k", EventNotifyURL: "http://example.com/hook",
		}})
		require.Error(t, err)
		assert.Contains(t, err.Error(), "https")
	})

	t.Run("SDK wait notify URL", func(t *testing.T) {
		t.Parallel()
		srv := &Server{config: &config.Config{WebhookRequireTLS: true}}
		_, err := srv.handleSDKWaitForEvent(context.Background(), &SDKWaitForEventInput{
			RunID: "run-1",
			Body:  SDKWaitForEventRequest{EventKey: "k", NotifyURL: "http://example.com/hook"},
		})
		require.True(t, isHumaStatusError(err, http.StatusBadRequest), "got %v", err)
	})
}

func TestWebhookDestinationsRejectUnlistedPublicPorts(t *testing.T) {
	t.Parallel()

	t.Run("webhook test", func(t *testing.T) {
		t.Parallel()
		srv := newTestServer(t, &APIStoreMock{}, &mockQueue{}, nil)
		_, err := srv.handleTestWebhook(context.Background(), &TestWebhookInput{Body: testWebhookRequest{URL: "https://93.184.216.34:9200/hook"}})
		require.True(t, isHumaStatusError(err, http.StatusBadRequest), "got %v", err)
	})

	t.Run("webhook subscription", func(t *testing.T) {
		t.Parallel()
		srv := newTestServerWithEncryptor(t, &APIStoreMock{}, &mockQueue{}, &mockEncryptor{})
		_, err := srv.handleCreateWebhookSubscription(context.Background(), &CreateWebhookSubscriptionInput{
			Body: CreateWebhookSubscriptionRequest{
				ProjectID: "proj-1", WebhookURL: "https://93.184.216.34:9200/hook", EventTypes: []string{"run.completed"},
			},
		})
		require.True(t, isHumaStatusError(err, http.StatusBadRequest), "got %v", err)
	})

	t.Run("api key rotation webhook", func(t *testing.T) {
		t.Parallel()
		srv := newTestServer(t, &APIStoreMock{}, &mockQueue{}, nil)
		ctx := context.WithValue(context.Background(), ctxScopesKey, []string{domain.PermissionAll})
		ctx = context.WithValue(ctx, ctxActorTypeKey, "api_key")
		ctx = context.WithValue(ctx, ctxProjectIDKey, "proj-1")
		days := 30
		_, err := srv.handleCreateAPIKey(ctx, &CreateAPIKeyInput{Body: CreateAPIKeyRequest{
			ProjectID: "proj-1", Name: "k", Scopes: []string{domain.PermissionJobsRead},
			RotationIntervalDays: &days, RotationWebhookURL: "https://93.184.216.34:9200/hook",
		}})
		require.True(t, isHumaStatusError(err, http.StatusBadRequest), "got %v", err)
	})
}
