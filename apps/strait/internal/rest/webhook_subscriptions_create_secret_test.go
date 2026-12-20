package rest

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

func TestCreateWebhookSubscription_ServerGeneratesSecret_EVT070(t *testing.T) {
	t.Parallel()

	var storedSecret string
	ms := &APIStoreMock{
		CreateWebhookSubscriptionFunc: func(_ context.Context, sub *domain.WebhookSubscription) error {
			sub.ID = "sub-1"
			storedSecret = sub.Secret
			return nil
		},
	}
	enc := &mockEncryptor{}
	srv := newTestServerWithEncryptor(t, ms, &mockQueue{}, enc)

	body := `{"project_id":"proj-1","webhook_url":"https://example.com/hook","event_types":["run.completed"]}`
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v2/webhook-subscriptions", body))
	require.Equal(t, http.StatusCreated,
		w.Code,
	)

	var resp CreateWebhookSubscriptionResponse
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &resp))
	require.NotEmpty(t, resp.SigningSecret)
	require.False(t, len(resp.SigningSecret) !=
		len("whsec_")+64 ||
		resp.SigningSecret[:6] != "whsec_")

	requireBase64EncryptedSecretPlaintext(t, enc, storedSecret, resp.SigningSecret)
	assert.Equal(t, "sub-1", resp.ID)
	assert.True(t, resp.Enabled)
}

func TestCreateWebhookSubscription_TheServerMakesTheSecret_EVT071(t *testing.T) {
	t.Parallel()

	var storedSecret string
	ms := &APIStoreMock{
		CreateWebhookSubscriptionFunc: func(_ context.Context, sub *domain.WebhookSubscription) error {
			sub.ID = "sub-1"
			storedSecret = sub.Secret
			return nil
		},
	}
	enc := &mockEncryptor{}
	srv := newTestServerWithEncryptor(t, ms, &mockQueue{}, enc)

	body := `{"project_id":"proj-1","webhook_url":"https://example.com/hook","event_types":["run.completed"]}`
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v2/webhook-subscriptions", body))
	require.Equal(t, http.StatusCreated,
		w.Code,
	)

	var resp struct {
		SigningSecret string `json:"signing_secret"`
	}
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &resp))

	requireBase64EncryptedSecretPlaintext(t, enc, storedSecret, resp.SigningSecret)
	require.Len(t,
		resp.SigningSecret,
		len("whsec_")+64)
}
