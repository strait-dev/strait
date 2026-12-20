//nolint:nilnil // test doubles answer "nothing there" with nil, nil
package rest

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/go-chi/chi/v5"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

func TestHandleTestWebhook_TargetUnreachable_EVT147(t *testing.T) {
	t.Parallel()

	srv := newTestServer(t, &APIStoreMock{}, nil, nil)
	srv.config.AllowPrivateEndpoints = true

	// Nothing listens on port 1, so the connection is refused at once. An
	// address that never answers would hold the test for the client timeout.
	body := mustJSONBytes(t, map[string]string{"url": "https://127.0.0.1:1/webhook"})
	r := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v2/webhook-subscriptions/test", strings.NewReader(string(body)))
	r.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()

	TypedHandler(srv, http.StatusOK, srv.handleTestWebhook)(w, r)
	require.Equal(t, http.StatusOK,
		w.Code)

	var resp map[string]any
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &resp))
	require.Equal(t, false, resp["success"])
	require.False(t, resp["error"] ==
		nil || resp["error"] == "")
}

func TestHandleTestWebhook_InvalidURL(t *testing.T) {
	t.Parallel()
	srv := newTestServer(t, &APIStoreMock{}, nil, nil)

	body := mustJSONBytes(t, map[string]string{"url": "not-a-url"})
	r := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v2/webhook-subscriptions/test", strings.NewReader(string(body)))
	r.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()

	TypedHandler(srv, http.StatusOK, srv.handleTestWebhook)(w, r)
	require.Equal(t, http.StatusUnprocessableEntity,

		w.Code)
}

func TestHandleTestWebhook_URLValidationErrorIsGeneric(t *testing.T) {
	t.Parallel()
	srv := newTestServer(t, &APIStoreMock{}, nil, nil)

	body := mustJSONBytes(t, map[string]string{"url": "https://127.0.0.1:8443/hook?token=secret"})
	r := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v2/webhook-subscriptions/test", strings.NewReader(string(body)))
	r.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()

	TypedHandler(srv, http.StatusOK, srv.handleTestWebhook)(w, r)
	require.Equal(t, http.StatusBadRequest,
		w.
			Code)

	response := w.Body.String()
	require.Contains(
		t, response, "invalid webhook URL")

	for _, leaked := range []string{"127.0.0.1", "token=secret", "private", "loopback"} {
		require.NotContains(t, response, leaked)
	}
}

func TestHandleTestWebhook_MissingURL(t *testing.T) {
	t.Parallel()
	srv := newTestServer(t, &APIStoreMock{}, nil, nil)

	r := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v2/webhook-subscriptions/test", strings.NewReader(`{}`))
	r.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()

	TypedHandler(srv, http.StatusOK, srv.handleTestWebhook)(w, r)
	require.Equal(t, http.StatusUnprocessableEntity,

		w.Code)
}

func TestHandleReplayWebhookDelivery_Success(t *testing.T) {
	t.Parallel()
	ms := &APIStoreMock{
		GetWebhookDeliveryFunc: func(_ context.Context, _ string, id string) (*domain.WebhookDelivery, error) {
			return &domain.WebhookDelivery{
				ID:       id,
				JobID:    "job-1",
				RunID:    "run-1",
				Status:   domain.WebhookStatusDelivered,
				Attempts: 1,
			}, nil
		},
		GetJobFunc: func(_ context.Context, id string) (*domain.Job, error) {
			return &domain.Job{ID: id, ProjectID: "proj-1"}, nil
		},
		ReplayWebhookDeliveryFunc: func(_ context.Context, _, _ string) (*domain.WebhookDelivery, error) {
			return &domain.WebhookDelivery{
				ID:         "new-replay-id",
				WebhookURL: "https://user:pass@hooks.example.com/private/path?token=secret#frag",
				Status:     domain.WebhookStatusPending,
			}, nil
		},
	}
	srv := newTestServer(t, ms, nil, nil)

	r := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v2/webhook-deliveries/del-1/replay", nil)
	r.Header.Set("X-Internal-Secret", "test-secret-value")
	rctx := chi.NewRouteContext()
	rctx.URLParams.Add("webhook_delivery_id", "del-1")
	r = r.WithContext(context.WithValue(r.Context(), chi.RouteCtxKey, rctx))
	r = r.WithContext(context.WithValue(r.Context(), ctxProjectIDKey, "proj-1"))
	w := httptest.NewRecorder()

	TypedHandler(srv, http.StatusCreated, srv.handleReplayWebhookDelivery)(w, r)
	require.Equal(t, http.StatusCreated,
		w.Code,
	)
	body := w.Body.String()
	require.NotContains(t, body, "token=secret")
	require.NotContains(t, body, "user:pass")
	require.NotContains(t, body, "/private/path")
	require.Contains(
		t, body, "https://hooks.example.com")
}

func TestHandleReplayWebhookDelivery_WrongProject(t *testing.T) {
	t.Parallel()
	ms := &APIStoreMock{
		GetWebhookDeliveryFunc: func(_ context.Context, _, _ string) (*domain.WebhookDelivery, error) {
			return &domain.WebhookDelivery{ID: "del-1", JobID: "job-1"}, nil
		},
		GetJobFunc: func(_ context.Context, _ string) (*domain.Job, error) {
			return &domain.Job{ID: "job-1", ProjectID: "other-project"}, nil
		},
	}
	srv := newTestServer(t, ms, nil, nil)

	r := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v2/webhook-deliveries/del-1/replay", nil)
	rctx := chi.NewRouteContext()
	rctx.URLParams.Add("webhook_delivery_id", "del-1")
	r = r.WithContext(context.WithValue(r.Context(), chi.RouteCtxKey, rctx))
	r = r.WithContext(context.WithValue(r.Context(), ctxProjectIDKey, "my-project"))
	w := httptest.NewRecorder()

	TypedHandler(srv, http.StatusCreated, srv.handleReplayWebhookDelivery)(w, r)
	require.Equal(t, http.StatusNotFound,
		w.Code,
	)
}

func TestHandleReplayWebhookDelivery_JobLookupUnavailableDenied(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		jobErr     error
		wantStatus int
	}{
		{name: "lookup error", jobErr: errors.New("job lookup failed"), wantStatus: http.StatusInternalServerError},
		{name: "missing job", wantStatus: http.StatusNotFound},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			ms := &APIStoreMock{
				GetWebhookDeliveryFunc: func(_ context.Context, _, _ string) (*domain.WebhookDelivery, error) {
					return &domain.WebhookDelivery{ID: "del-1", JobID: "job-1"}, nil
				},
				GetJobFunc: func(_ context.Context, id string) (*domain.Job, error) {
					require.Equal(t, "job-1", id)

					return nil, tt.jobErr
				},
				ReplayWebhookDeliveryFunc: func(_ context.Context, _, _ string) (*domain.WebhookDelivery, error) {
					require.Fail(t, "ReplayWebhookDelivery must not be called when delivery access is denied")
					return nil, nil
				},
			}
			srv := newTestServer(t, ms, nil, nil)

			r := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v2/webhook-deliveries/del-1/replay", nil)
			rctx := chi.NewRouteContext()
			rctx.URLParams.Add("webhook_delivery_id", "del-1")
			r = r.WithContext(context.WithValue(r.Context(), chi.RouteCtxKey, rctx))
			r = r.WithContext(context.WithValue(r.Context(), ctxProjectIDKey, "my-project"))
			w := httptest.NewRecorder()

			TypedHandler(srv, http.StatusCreated, srv.handleReplayWebhookDelivery)(w, r)
			require.Equal(t, tt.wantStatus, w.Code)
		})
	}
}

func TestHandleReplayWebhookDelivery_EnvironmentScopedCallerCannotReplayOtherEnvironment(t *testing.T) {
	t.Parallel()
	ms := &APIStoreMock{
		GetWebhookDeliveryFunc: func(_ context.Context, _, _ string) (*domain.WebhookDelivery, error) {
			return &domain.WebhookDelivery{ID: "del-1", JobID: "job-1", ProjectID: "proj-1"}, nil
		},
		GetJobFunc: func(_ context.Context, _ string) (*domain.Job, error) {
			return &domain.Job{ID: "job-1", ProjectID: "proj-1", EnvironmentID: "env-staging"}, nil
		},
		ReplayWebhookDeliveryFunc: func(_ context.Context, _, _ string) (*domain.WebhookDelivery, error) {
			require.Fail(t,

				"ReplayWebhookDelivery should not be called for a mismatched environment")
			return nil, nil
		},
	}
	srv := newTestServer(t, ms, nil, nil)
	ctx := context.WithValue(context.Background(), ctxProjectIDKey, "proj-1")
	ctx = context.WithValue(ctx, ctxEnvironmentIDKey, "env-prod")

	_, err := srv.handleReplayWebhookDelivery(ctx, &ReplayWebhookDeliveryInput{ID: "del-1"})
	require.True(
		t, isHumaStatusError(err, http.
			StatusNotFound))
}

func TestHandleReplayWebhookDelivery_EnvironmentScopedCallerCannotReplayUnscopedSubscriptionDelivery(t *testing.T) {
	t.Parallel()
	ms := &APIStoreMock{
		GetWebhookDeliveryFunc: func(_ context.Context, _, _ string) (*domain.WebhookDelivery, error) {
			return &domain.WebhookDelivery{ID: "del-1", ProjectID: "proj-1", SubscriptionID: "sub-1"}, nil
		},
		ReplayWebhookDeliveryFunc: func(_ context.Context, _, _ string) (*domain.WebhookDelivery, error) {
			require.Fail(t,

				"ReplayWebhookDelivery should not be called for an env-scoped caller without job environment")
			return nil, nil
		},
	}
	srv := newTestServer(t, ms, nil, nil)
	ctx := context.WithValue(context.Background(), ctxProjectIDKey, "proj-1")
	ctx = context.WithValue(ctx, ctxEnvironmentIDKey, "env-prod")

	_, err := srv.handleReplayWebhookDelivery(ctx, &ReplayWebhookDeliveryInput{ID: "del-1"})
	require.True(
		t, isHumaStatusError(err, http.
			StatusNotFound))
}

func TestHandleReplayWebhookDelivery_NotFound(t *testing.T) {
	t.Parallel()
	ms := &APIStoreMock{
		GetWebhookDeliveryFunc: func(context.Context, string, string) (*domain.WebhookDelivery, error) {
			return nil, store.ErrWebhookDeliveryNotFound
		},
	}
	srv := newTestServer(t, ms, nil, nil)

	r := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v2/webhook-deliveries/del-1/replay", nil)
	rctx := chi.NewRouteContext()
	rctx.URLParams.Add("webhook_delivery_id", "del-1")
	r = r.WithContext(context.WithValue(r.Context(), chi.RouteCtxKey, rctx))
	r = r.WithContext(context.WithValue(r.Context(), ctxProjectIDKey, "proj-1"))
	w := httptest.NewRecorder()

	TypedHandler(srv, http.StatusCreated, srv.handleReplayWebhookDelivery)(w, r)
	require.Equal(t, http.StatusNotFound,
		w.Code,
	)
}

func TestWebhookSubscriptionTestRunsOutsideTheRequestTx_EVT356(t *testing.T) {
	t.Parallel()
	for path, want := range map[string]bool{
		"/v2/webhook-subscriptions/sub_1/test":          true,
		"/v2/webhook-subscriptions/test":                true,
		"/v2/jobs/job_1/endpoint/verify":                true,
		"/v2/jobs/job_1/endpoint":                       false,
		"/v2/jobs//endpoint/verify":                     false,
		"/v2/jobs/job_1/x/endpoint/verify":              false,
		"/v2/webhook-subscriptions//test":               false,
		"/v2/webhook-subscriptions/sub_1/x/test":        false,
		"/v2/webhook-subscriptions/sub_1/rotate-secret": false,
	} {
		r := httptest.NewRequestWithContext(t.Context(), http.MethodPost, path, nil)
		require.Equal(t, want, bypassRLSTxBuffer(r), "EVT-356 %s", path)
	}
	r := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/v2/webhook-subscriptions/sub_1/test", nil)
	require.False(t, bypassRLSTxBuffer(r), "EVT-356 only the POST that sends the test skips the transaction")
}
