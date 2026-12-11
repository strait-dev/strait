package notification

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/httputil"
)

// secRedirectFixture serves a 302 to a second server that counts its hits.
func secRedirectFixture(t *testing.T) (frontURL string, targetHits *atomic.Int32) {
	t.Helper()
	targetHits = &atomic.Int32{}
	target := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, _ *http.Request) {
		targetHits.Add(1)
	}))
	t.Cleanup(target.Close)
	front := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, target.URL+"/internal", http.StatusFound)
	}))
	t.Cleanup(front.Close)
	return front.URL, targetHits
}

// TestSecurityOutboundNotification pins that a notification sender never
// follows a redirect from a channel's receiver.
func TestSecurityOutboundNotification(t *testing.T) {
	t.Parallel()

	delivery := &domain.NotificationDelivery{
		ID:          "sec-021",
		EventType:   "run.failed",
		Payload:     json.RawMessage(`{"run_id":"run-1"}`),
		MaxAttempts: 1,
	}

	t.Run("SEC-021 the webhook sender does not follow a redirect", func(t *testing.T) {
		t.Parallel()

		frontURL, targetHits := secRedirectFixture(t)
		cfg, err := json.Marshal(map[string]string{"url": frontURL})
		require.NoError(t, err)

		sender := NewWebhookSender(nil, WithAllowPrivateEndpoints(true))
		_ = sender.Send(context.Background(), &domain.NotificationChannel{Config: cfg}, delivery)

		assert.EqualValues(t, 0, targetHits.Load(), "the redirect target must never be contacted")
	})

	for _, tc := range []struct {
		name   string
		client func() *http.Client
		send   func(c *http.Client, ctx context.Context, ch *domain.NotificationChannel) error
	}{
		{
			name:   "slack sender",
			client: func() *http.Client { return NewSlackSender(nil, httputil.Strict()).client },
			send: func(c *http.Client, ctx context.Context, ch *domain.NotificationChannel) error {
				return NewSlackSender(c, httputil.Strict()).Send(ctx, ch, delivery)
			},
		},
		{
			name:   "discord sender",
			client: func() *http.Client { return NewDiscordSender(nil, httputil.Strict()).client },
			send: func(c *http.Client, ctx context.Context, ch *domain.NotificationChannel) error {
				return NewDiscordSender(c, httputil.Strict()).Send(ctx, ch, delivery)
			},
		},
	} {
		t.Run("SEC-021 the "+tc.name+" does not follow a redirect", func(t *testing.T) {
			t.Parallel()

			frontURL, targetHits := secRedirectFixture(t)

			// The production client keeps its own redirect policy; only the
			// transport is swapped so the loopback fixture is reachable.
			prod := tc.client()
			require.NotNil(t, prod.CheckRedirect, "the production client must set a redirect policy")
			probe := &http.Client{Transport: http.DefaultTransport, CheckRedirect: prod.CheckRedirect}

			req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, frontURL, http.NoBody)
			require.NoError(t, err)
			resp, err := probe.Do(req)
			require.NoError(t, err)
			defer resp.Body.Close()
			assert.Equal(t, http.StatusFound, resp.StatusCode)
			assert.EqualValues(t, 0, targetHits.Load(), "the redirect target must never be contacted")
		})
	}

	t.Run("SEC-023 the webhook sender refuses an internal receiver by default", func(t *testing.T) {
		t.Parallel()

		var hits atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			hits.Add(1)
			w.WriteHeader(http.StatusOK)
		}))
		defer srv.Close()
		cfg, err := json.Marshal(map[string]string{"url": srv.URL})
		require.NoError(t, err)

		err = NewWebhookSender(nil).Send(context.Background(), &domain.NotificationChannel{Config: cfg}, delivery)
		require.Error(t, err)
		assert.EqualValues(t, 0, hits.Load(), "the receiver must see no request")
	})
}
