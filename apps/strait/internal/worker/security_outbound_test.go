package worker

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"strait/internal/dispatch"
	"strait/internal/domain"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestSecurityOutboundWorker pins that neither the job dispatch client nor
// the webhook client follows a redirect from a customer endpoint.
func TestSecurityOutboundWorker(t *testing.T) {
	probe := func(t *testing.T, client *http.Client) {
		t.Helper()
		var targetHits atomic.Int32
		target := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, _ *http.Request) {
			targetHits.Add(1)
		}))
		defer target.Close()
		front := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			http.Redirect(w, r, target.URL+"/internal", http.StatusTemporaryRedirect)
		}))
		defer front.Close()

		resp, err := client.Post(front.URL, "application/json", nil)
		require.NoError(t, err)
		defer resp.Body.Close()

		assert.Equal(t, http.StatusTemporaryRedirect, resp.StatusCode)
		assert.EqualValues(t, 0, targetHits.Load(), "the redirect target must never be contacted")
	}

	t.Run("SEC-021 the job dispatch client does not follow a redirect", func(t *testing.T) {
		// Private endpoints are allowed only so the loopback fixture is
		// reachable on the first hop; the redirect policy is what is under test.
		probe(t, resolveExecutorHTTPClient(ExecutorConfig{AllowPrivateEndpoints: true, ExecutorHTTPTimeout: 5 * time.Second}))
	})

	t.Run("SEC-021 the webhook client does not follow a redirect", func(t *testing.T) {
		require.NotNil(t, webhookClient.CheckRedirect)
		probe(t, &http.Client{Transport: http.DefaultTransport, CheckRedirect: webhookClient.CheckRedirect, Timeout: 5 * time.Second})
	})
}

// TestSecurityOutboundDispatchLimits pins the size and time limits on a
// customer endpoint's response during dispatch.
func TestSecurityOutboundDispatchLimits(t *testing.T) {
	run := &domain.JobRun{ID: "run-1", JobID: "job-1", Attempt: 1}

	t.Run("SEC-030 a huge success body is read only up to the cap", func(t *testing.T) {
		var written atomic.Int64
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusOK)
			chunk := []byte(strings.Repeat("a", 64*1024))
			for range 4096 {
				n, err := w.Write(chunk)
				written.Add(int64(n))
				if err != nil {
					return
				}
			}
		}))
		defer srv.Close()

		e := &Executor{httpClient: resolveExecutorHTTPClient(ExecutorConfig{AllowPrivateEndpoints: true, ExecutorHTTPTimeout: 10 * time.Second})}
		out, err := e.dispatchToEndpoint(context.Background(), srv.URL, run, nil)

		require.ErrorIs(t, err, dispatch.ErrResponseTooLarge)
		assert.Empty(t, out, "nothing over the response cap is stored")
		assert.Less(t, written.Load(), int64(256*1024*1024), "the sender is cut off before it finishes a 256 MiB body")
	})

	t.Run("SEC-030 a huge error body is capped in the error", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusInternalServerError)
			chunk := []byte(strings.Repeat("e", 64*1024))
			for range 4096 {
				if _, err := w.Write(chunk); err != nil {
					return
				}
			}
		}))
		defer srv.Close()

		e := &Executor{httpClient: resolveExecutorHTTPClient(ExecutorConfig{AllowPrivateEndpoints: true, ExecutorHTTPTimeout: 10 * time.Second})}
		_, err := e.dispatchToEndpoint(context.Background(), srv.URL, run, nil)

		var epErr *domain.EndpointError
		require.ErrorAs(t, err, &epErr)
		assert.LessOrEqual(t, len(epErr.Body), 1<<20)
	})

	t.Run("SEC-030 a slow endpoint is cut off at the client timeout", func(t *testing.T) {
		release := make(chan struct{})
		srv := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
			select {
			case <-release:
			case <-r.Context().Done():
			}
		}))
		defer srv.Close()
		defer close(release)

		e := &Executor{httpClient: resolveExecutorHTTPClient(ExecutorConfig{AllowPrivateEndpoints: true, ExecutorHTTPTimeout: 300 * time.Millisecond})}
		start := time.Now()
		_, err := e.dispatchToEndpoint(context.Background(), srv.URL, run, nil)

		require.Error(t, err)
		assert.Less(t, time.Since(start), 5*time.Second)
	})
}
