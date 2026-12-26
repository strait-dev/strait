package scheduler

import (
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/httputil"
)

//nolint:paralleltest // swaps the global DNS lookup
func TestSEC092_RotationWebhookNeverReachesMetadata(t *testing.T) {
	t.Cleanup(httputil.SetLookupHostForTest(func(string) ([]string, error) { return []string{"169.254.169.254"}, nil }))
	r := NewReaper(&mockReaperStore{}, time.Second, 30*time.Second, 0, 0, false, nil).WithAllowPrivateEndpoints(true)

	t.Run("SEC-092 the rotation webhook is refused before the new key is put in a request", func(t *testing.T) {
		for _, target := range []string{"https://imds.corp.example/rotate", "https://[fd00:ec2::254]/rotate"} {
			err := r.notifyRotationWebhook(t.Context(), target, nil, "old-key", "new-key", "strait_secret", "strait_secre", "proj-1")
			assert.ErrorContains(t, err, "metadata or link-local", target)
		}
	})

	t.Run("SEC-092 the rotation webhook client refuses it at the dial", func(t *testing.T) {
		req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, "https://imds.corp.example/rotate", http.NoBody)
		require.NoError(t, err)

		resp, err := r.rotationWebhookClientForRequest().Do(req)
		if resp != nil {
			_ = resp.Body.Close()
		}

		require.Error(t, err)
		assert.Contains(t, httputil.SanitizeHTTPClientError(err), "ssrf: blocked metadata or link-local address")
	})
}
