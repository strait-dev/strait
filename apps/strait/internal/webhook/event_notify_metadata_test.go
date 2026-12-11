package webhook

import (
	"log/slog"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/httputil"
)

//nolint:paralleltest,tparallel // swaps process state through httputil.SetLookupHostForTest
func TestSEC092_WebhookDeliveryNeverReachesMetadata(t *testing.T) {
	t.Cleanup(httputil.SetLookupHostForTest(func(string) ([]string, error) { return []string{"169.254.169.254"}, nil }))

	for name, opts := range map[string][]DeliveryWorkerOption{
		"the default transport": {WithAllowPrivateEndpoints(true)},
		"a tuned transport":     {WithAllowPrivateEndpoints(true), WithHTTPTransport(time.Second, time.Second, 2, 2)},
	} {
		t.Run("SEC-092 webhook delivery with "+name+" refuses a name that resolves to metadata", func(t *testing.T) {
			w := NewDeliveryWorker(&mockDeliveryStore{}, slog.Default(), opts...)
			req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, "http://imds.corp.example/latest/meta-data/", http.NoBody)
			require.NoError(t, err)

			resp, err := w.client.Do(req)
			if resp != nil {
				_ = resp.Body.Close()
			}

			require.Error(t, err)
			assert.Contains(t, httputil.SanitizeHTTPClientError(err), "ssrf: blocked metadata or link-local address")
		})
	}
}
