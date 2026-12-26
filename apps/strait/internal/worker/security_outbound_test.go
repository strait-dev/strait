package worker

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/dispatch"
	"strait/internal/domain"
)

// TestSecurityOutboundWorker pins that the job dispatch client does not follow
// a redirect from a customer endpoint.
func TestSecurityOutboundWorker(t *testing.T) {
	t.Parallel()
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

		req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, front.URL, http.NoBody)
		require.NoError(t, err)
		req.Header.Set("Content-Type", "application/json")
		resp, err := client.Do(req)
		require.NoError(t, err)
		defer resp.Body.Close()

		assert.Equal(t, http.StatusTemporaryRedirect, resp.StatusCode)
		assert.EqualValues(t, 0, targetHits.Load(), "the redirect target must never be contacted")
	}

	t.Run("SEC-021 the job dispatch client does not follow a redirect", func(t *testing.T) {
		t.Parallel()
		// Private endpoints are allowed only so the loopback fixture is
		// reachable on the first hop; the redirect policy is what is under test.
		probe(t, resolveExecutorHTTPClient(ExecutorConfig{AllowPrivateEndpoints: true}))
	})
}

// TestSecurityOutboundDispatchLimits pins the size and time limits on a
// customer endpoint's response during dispatch.
//
//nolint:paralleltest,tparallel // the subtests share one fixture and run in order
func TestSecurityOutboundDispatchLimits(t *testing.T) {
	t.Parallel()
	run := &domain.JobRun{ProjectID: testProjectID, ID: "run-1", JobID: "job-1", Attempt: 1}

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

		e := &Executor{httpClient: resolveExecutorHTTPClient(ExecutorConfig{AllowPrivateEndpoints: true})}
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

		e := &Executor{httpClient: resolveExecutorHTTPClient(ExecutorConfig{AllowPrivateEndpoints: true})}
		_, err := e.dispatchToEndpoint(context.Background(), srv.URL, run, nil)

		var epErr *domain.EndpointError
		require.ErrorAs(t, err, &epErr)
		assert.LessOrEqual(t, len(epErr.Body), 1<<20)
	})

	t.Run("SEC-030 a slow endpoint is cut off at the attempt timeout, also of a job without one", func(t *testing.T) {
		release := make(chan struct{})
		srv := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
			select {
			case <-release:
			case <-r.Context().Done():
			}
		}))
		defer srv.Close()
		defer close(release)

		const timeout = 300 * time.Millisecond
		e := &Executor{httpClient: resolveExecutorHTTPClient(ExecutorConfig{AllowPrivateEndpoints: true}), defaultAttemptTimeout: timeout}
		unset := testJob(srv.URL, 1, 0)
		start := time.Now()
		ctx, cancel := attemptContext(context.Background(), run, e.dispatchTimeout(unset, defaultExecutionPolicy(unset), nil))
		defer cancel()
		_, err := e.dispatchToEndpoint(ctx, srv.URL, run, nil)

		require.Error(t, err)
		assert.Less(t, time.Since(start), 5*time.Second)
	})
}
