package logdrain

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

// testOperatorWebhook points a sender at a local server, which its own transport
// refuses to reach.
func testOperatorWebhook(server *httptest.Server, path string) *OperatorWebhook {
	w := NewOperatorWebhook(server.URL + path)
	w.client.Transport = server.Client().Transport
	w.backoff = time.Millisecond
	return w
}

func TestOperatorWebhook_ProjectDeleteRequested(t *testing.T) {
	t.Parallel()

	deleted := domain.ProjectDelete{
		ProjectID: "proj-1", OrgID: "org-1", DeletedAt: time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC),
	}

	t.Run("posts the delete and when its record can be erased", func(t *testing.T) {
		t.Parallel()
		var got map[string]string
		server := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
			assert.NoError(t, json.NewDecoder(r.Body).Decode(&got))
		}))
		defer server.Close()

		require.NoError(t, testOperatorWebhook(server, "/hook").ProjectDeleteRequested(t.Context(), deleted))

		assert.Equal(t, "project.delete_requested", got["event"])
		assert.Equal(t, "proj-1", got["project_id"])
		assert.Equal(t, "org-1", got["organization_id"])
		assert.Equal(t, "2026-01-31T12:00:00Z", got["erase_after"])
		assert.Contains(t, got["text"], "proj-1")
	})

	t.Run("tries again, then reports the status without the URL", func(t *testing.T) {
		t.Parallel()
		var calls atomic.Int32
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			calls.Add(1)
			w.WriteHeader(http.StatusBadGateway)
		}))
		defer server.Close()

		err := testOperatorWebhook(server, "/secret-token").ProjectDeleteRequested(t.Context(), deleted)

		require.ErrorContains(t, err, "502")
		assert.NotContains(t, err.Error(), "secret-token")
		assert.EqualValues(t, operatorWebhookAttempts, calls.Load())
	})

	t.Run("follows no redirect", func(t *testing.T) {
		t.Parallel()
		var followed atomic.Bool
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/elsewhere" {
				followed.Store(true)
				return
			}
			http.Redirect(w, r, "/elsewhere", http.StatusTemporaryRedirect)
		}))
		defer server.Close()

		err := testOperatorWebhook(server, "/hook").ProjectDeleteRequested(t.Context(), deleted)

		require.ErrorContains(t, err, "307")
		assert.False(t, followed.Load())
	})

	t.Run("its own transport refuses a private address", func(t *testing.T) {
		t.Parallel()
		var calls atomic.Int32
		server := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { calls.Add(1) }))
		defer server.Close()
		w := NewOperatorWebhook(server.URL + "/secret-token")
		w.backoff = time.Millisecond

		err := w.ProjectDeleteRequested(t.Context(), deleted)

		require.Error(t, err)
		assert.NotContains(t, err.Error(), "secret-token")
		assert.Zero(t, calls.Load())
	})
}
