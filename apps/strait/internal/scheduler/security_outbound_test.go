package scheduler

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestSecurityOutboundRotationWebhook pins that the API key rotation webhook
// never follows a redirect from the receiver, even when the injected client
// carries no redirect policy of its own.
func TestSecurityOutboundRotationWebhook(t *testing.T) {
	t.Parallel()
	t.Run("SEC-021 the rotation webhook does not follow a redirect", func(t *testing.T) {
		t.Parallel()
		var targetHits atomic.Int32
		target := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, _ *http.Request) {
			targetHits.Add(1)
		}))
		defer target.Close()
		front := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			http.Redirect(w, r, target.URL+"/internal", http.StatusTemporaryRedirect)
		}))
		defer front.Close()

		r := newSignedAutoRotateReaper(&mockAutoRotateStore{})
		r.allowPrivateEndpoints = true
		r.rotationWebhookClient = &http.Client{Transport: http.DefaultTransport}

		err := r.notifyRotationWebhook(context.Background(), front.URL, rotationWebhookSecretForTest(),
			"old-key", "new-key", "strait_secret", "strait_prefix", "proj-1")

		require.Error(t, err, "a redirect response is not a successful delivery")
		assert.EqualValues(t, 0, targetHits.Load(), "the redirect target must never be contacted")
	})

	t.Run("SEC-023 the rotation webhook refuses an internal receiver by default", func(t *testing.T) {
		t.Parallel()
		var hits atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			hits.Add(1)
			w.WriteHeader(http.StatusOK)
		}))
		defer srv.Close()

		r := newSignedAutoRotateReaper(&mockAutoRotateStore{})
		err := r.notifyRotationWebhook(context.Background(), srv.URL, rotationWebhookSecretForTest(),
			"old-key", "new-key", "strait_secret", "strait_prefix", "proj-1")

		require.Error(t, err)
		assert.EqualValues(t, 0, hits.Load(), "the receiver must see no request")
	})
}
