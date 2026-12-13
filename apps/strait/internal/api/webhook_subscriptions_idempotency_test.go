package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

// TestEVT078_RepeatedCreateKeepsOneSubscriptionAndNoCachedSecret covers a client
// that retries a subscription create with the same Idempotency-Key. The signing
// secret is shown once, so the create route never writes a replay record; the
// retry cannot replay the first response and stops at the duplicate guard.
func TestEVT078_RepeatedCreateKeepsOneSubscriptionAndNoCachedSecret(t *testing.T) {
	t.Parallel()

	t.Run("EVT-078 a repeated create gets 409, keeps one subscription and caches no secret", func(t *testing.T) {
		t.Parallel()

		var mu sync.Mutex
		created := map[string]bool{}
		var idempotencyTouches int
		ms := &APIStoreMock{
			CreateWebhookSubscriptionFunc: func(_ context.Context, sub *domain.WebhookSubscription) error {
				mu.Lock()
				defer mu.Unlock()
				if created[sub.WebhookURL] {
					return store.ErrWebhookSubscriptionDuplicate
				}
				created[sub.WebhookURL] = true
				sub.ID = "sub-created"
				sub.CreatedAt = time.Now()
				return nil
			},
			TryAcquireIdempotencyKeyFunc: func(context.Context, store.ProjectScope, string, string, time.Duration) (string, int, http.Header, []byte, error) {
				mu.Lock()
				defer mu.Unlock()
				idempotencyTouches++
				return store.IdempotencyAcquired, 0, nil, nil, nil
			},
			CompleteIdempotencyKeyFunc: func(context.Context, store.ProjectScope, string, int, http.Header, []byte) error {
				mu.Lock()
				defer mu.Unlock()
				idempotencyTouches++
				return nil
			},
		}
		srv := newTestServerWithEncryptor(t, ms, &mockQueue{}, &mockEncryptor{})

		send := func() *httptest.ResponseRecorder {
			req := authedProjectRequest(http.MethodPost, "/v1/webhooks/subscriptions",
				`{"project_id":"proj-1","webhook_url":"https://example.com/hook","event_types":["run.completed"]}`, "proj-1")
			req.Header.Set("Idempotency-Key", "create-sub-once")
			w := httptest.NewRecorder()
			srv.ServeHTTP(w, req)
			return w
		}

		first := send()
		require.Equal(t, http.StatusCreated, first.Code)
		var created201 struct {
			SigningSecret string `json:"signing_secret"`
		}
		require.NoError(t, json.Unmarshal(first.Body.Bytes(), &created201))
		require.NotEmpty(t, created201.SigningSecret)

		second := send()
		assert.Equal(t, http.StatusConflict, second.Code, "the retry stops at the duplicate guard")
		assert.NotContains(t, second.Body.String(), created201.SigningSecret, "the retry never re-exposes the secret")
		assert.NotContains(t, second.Body.String(), "whsec_")

		mu.Lock()
		defer mu.Unlock()
		assert.Len(t, created, 1, "one subscription exists")
		assert.Zero(t, idempotencyTouches, "no replay record is written, so the secret cannot be cached")
	})
}
