//nolint:nilnil // test doubles answer "nothing there" with nil, nil
package rest

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/danielgtaylor/huma/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

func TestHandleCreateWebhookSubscription_Success(t *testing.T) {
	t.Parallel()

	called := false
	ms := &APIStoreMock{
		CreateWebhookSubscriptionFunc: func(_ context.Context, sub *domain.WebhookSubscription) error {
			called = true
			sub.ID = "sub-1"
			sub.CreatedAt = time.Now().UTC()
			return nil
		},
	}

	srv := newTestServerWithEncryptor(t, ms, &mockQueue{}, &mockEncryptor{})

	body := `{"project_id":"proj-1","webhook_url":"https://example.com/hook","event_types":["run.completed"]}`
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v2/webhook-subscriptions", body))
	require.Equal(t, http.StatusCreated,
		w.Code,
	)
	require.True(
		t, called)
}

func TestHandleListWebhookSubscriptions_Success(t *testing.T) {
	t.Parallel()

	ms := &APIStoreMock{
		ListWebhookSubscriptionsFunc: func(_ context.Context, projectID string) ([]domain.WebhookSubscription, error) {
			require.Equal(t, "proj-1", projectID)

			return []domain.WebhookSubscription{{ID: "sub-1", ProjectID: projectID, WebhookURL: "https://example.com/hook", EventTypes: []string{"run.failed"}, Active: true}}, nil
		},
	}

	srv := newTestServerWithEncryptor(t, ms, &mockQueue{}, &mockEncryptor{})

	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedProjectRequest(http.MethodGet, "/v2/webhook-subscriptions", "", "proj-1"))
	require.Equal(t, http.StatusOK,
		w.Code)

	var page Page[WebhookSubscriptionResponse]
	require.NoError(t, json.Unmarshal(w.Body.
		Bytes(), &page,
	))
	subs := page.Data
	require.Len(t, subs, 1)
	assert.True(t, subs[0].Enabled)
	assert.Equal(t, []domain.RunKind{}, subs[0].Kinds)
}

func TestWebhookSubscriptions_EnvironmentScopedKeyRejected(t *testing.T) {
	t.Parallel()

	ctx := context.WithValue(context.Background(), ctxProjectIDKey, "proj-1")
	ctx = context.WithValue(ctx, ctxEnvironmentIDKey, "env-staging")

	srv := newTestServer(t, &APIStoreMock{
		CreateWebhookSubscriptionFunc: func(context.Context, *domain.WebhookSubscription) error {
			require.Fail(t,

				"CreateWebhookSubscription must not be called for environment-scoped caller")
			return nil
		},
		ListWebhookSubscriptionsFunc: func(context.Context, string) ([]domain.WebhookSubscription, error) {
			require.Fail(t,

				"ListWebhookSubscriptions must not be called for environment-scoped caller")
			return nil, nil
		},
		GetWebhookSubscriptionFunc: func(context.Context, string) (*domain.WebhookSubscription, error) {
			require.Fail(t,

				"GetWebhookSubscription must not be called for environment-scoped caller")
			return nil, nil
		},
		RotateWebhookSecretFunc: func(context.Context, store.ProjectScope, string, string, time.Time) error {
			require.Fail(t,

				"RotateWebhookSecret must not be called for environment-scoped caller")
			return nil
		},
	}, &mockQueue{}, nil)

	cases := []struct {
		name string
		call func() error
	}{
		{
			name: "create",
			call: func() error {
				_, err := srv.handleCreateWebhookSubscription(ctx, &CreateWebhookSubscriptionInput{Body: CreateWebhookSubscriptionRequest{
					ProjectID:  "proj-1",
					WebhookURL: "https://example.com/hook",
					EventTypes: []string{"run.completed"},
				}})
				return err
			},
		},
		{
			name: "list",
			call: func() error {
				_, err := srv.handleListWebhookSubscriptions(ctx, &ListWebhookSubscriptionsInput{})
				return err
			},
		},
		{
			name: "delete",
			call: func() error {
				_, err := srv.handleDeleteWebhookSubscription(ctx, &DeleteWebhookSubscriptionInput{ID: "sub-1"})
				return err
			},
		},
		{
			name: "rotate",
			call: func() error {
				_, err := srv.handleRotateWebhookSecret(ctx, &RotateWebhookSecretInput{ID: "sub-1"})
				return err
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			err := tc.call()
			var statusErr huma.StatusError
			require.ErrorAs(
				t, err, &statusErr)
			require.Equal(t, http.StatusForbidden,
				statusErr.
					GetStatus())
		})
	}
}

func TestHandleDeleteWebhookSubscription_NotFound_EVT087(t *testing.T) {
	t.Parallel()

	ms := &APIStoreMock{
		GetWebhookSubscriptionFunc: func(_ context.Context, _ string) (*domain.WebhookSubscription, error) {
			return nil, store.ErrWebhookSubscriptionNotFound
		},
		DeleteWebhookSubscriptionFunc: func(_ context.Context, _ store.ProjectScope, _ string) error {
			return store.ErrWebhookSubscriptionNotFound
		},
	}

	srv := newTestServerWithEncryptor(t, ms, &mockQueue{}, &mockEncryptor{})

	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedRequest(http.MethodDelete, "/v2/webhook-subscriptions/sub-missing", ""))
	require.Equal(t, http.StatusNotFound,
		w.
			Code)
}

func TestHandleCreateWebhookSubscription_InvalidEventType(t *testing.T) {
	t.Parallel()
	srv := newTestServer(t, &APIStoreMock{}, &mockQueue{}, nil)

	body := `{"project_id":"proj-1","webhook_url":"https://example.com/hook","event_types":["invalid.event"]}`
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v2/webhook-subscriptions", body))
	require.Equal(t, http.StatusBadRequest,

		w.Code)
}
