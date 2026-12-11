package dispatch

import (
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/httputil"
)

// A job endpoint saved while its name did not resolve is judged again when it is
// called, with ALLOW_PRIVATE_ENDPOINTS on too.
//
//nolint:paralleltest // swaps the global DNS lookup
func TestSEC092_JobDispatchNeverReachesMetadata(t *testing.T) {
	t.Cleanup(httputil.SetLookupHostForTest(func(string) ([]string, error) { return []string{"169.254.169.254"}, nil }))
	client := NewHTTPClient(HTTPClientConfig{AllowPrivateEndpoints: true, Timeout: 5 * time.Second})

	t.Run("SEC-092 a job endpoint that resolves to metadata is blocked and not retried", func(t *testing.T) {
		req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, "http://imds.corp.example/latest/meta-data/", http.NoBody)
		require.NoError(t, err)

		resp, err := client.Do(req)
		if resp != nil {
			_ = resp.Body.Close()
		}

		require.Error(t, err)
		sent := newTransportError(err)
		require.ErrorIs(t, sent, ErrTargetBlocked)
		assert.ErrorContains(t, sent, "ssrf: blocked metadata or link-local address")
	})
}
