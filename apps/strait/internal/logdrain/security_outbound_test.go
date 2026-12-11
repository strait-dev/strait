package logdrain

import (
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestSecurityOutboundDrains pins that neither the run event drain nor the
// audit SIEM drain follows a redirect from its receiver.
func TestSecurityOutboundDrains(t *testing.T) {
	t.Parallel()

	probe := func(t *testing.T, prod *http.Client) {
		t.Helper()
		var targetHits atomic.Int32
		target := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, _ *http.Request) {
			targetHits.Add(1)
		}))
		defer target.Close()
		front := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			http.Redirect(w, r, target.URL+"/internal", http.StatusFound)
		}))
		defer front.Close()

		require.NotNil(t, prod.CheckRedirect, "the production client must set a redirect policy")
		c := &http.Client{Transport: http.DefaultTransport, CheckRedirect: prod.CheckRedirect, Timeout: 5 * time.Second}
		req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, front.URL, http.NoBody)
		require.NoError(t, err)
		req.Header.Set("Content-Type", "application/json")
		resp, err := c.Do(req)
		require.NoError(t, err)
		defer resp.Body.Close()

		assert.Equal(t, http.StatusFound, resp.StatusCode)
		assert.EqualValues(t, 0, targetHits.Load(), "the redirect target must never be contacted")
	}

	t.Run("SEC-021 the run event drain does not follow a redirect", func(t *testing.T) {
		t.Parallel()

		probe(t, newTestService().client)
	})

	t.Run("SEC-021 the audit SIEM drain does not follow a redirect", func(t *testing.T) {
		t.Parallel()

		probe(t, NewAuditSIEMDrain("https://siem.example.com/ingest", "token", 10, time.Second).client)
	})
}
