package worker

import (
	"context"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

// The ENDPOINT_URL override is judged by the guard of the deployment, the one
// that accepted it at registration.
func TestEnvironmentOverrideFollowsTheDeploymentGuard(t *testing.T) {
	t.Parallel()

	// dispatch runs one run whose environment overrides the endpoint with the
	// URL override builds from the override server's port, and reports which
	// servers were called.
	dispatch := func(t *testing.T, allowPrivate bool, override func(overrideURL, port string) string) (overridden, original int32) {
		t.Helper()
		var overrideHits, originalHits atomic.Int32
		answer := func(hits *atomic.Int32) http.HandlerFunc {
			return func(w http.ResponseWriter, _ *http.Request) {
				hits.Add(1)
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(`{}`))
			}
		}
		overrideServer := httptest.NewServer(answer(&overrideHits))
		t.Cleanup(overrideServer.Close)
		originalServer := httptest.NewServer(answer(&originalHits))
		t.Cleanup(originalServer.Close)
		parsed, err := url.Parse(overrideServer.URL)
		require.NoError(t, err)

		store := &mockExecutorStore{}
		store.getJobFn = func(_ context.Context, _ string) (*domain.Job, error) {
			job := testJob(originalServer.URL, 1, 5)
			job.EnvironmentID = "env-1"
			return job, nil
		}
		store.getResolvedEnvVarsFn = func(_ context.Context, _ string) (map[string]string, error) {
			return map[string]string{"ENDPOINT_URL": override(overrideServer.URL, parsed.Port())}, nil
		}
		pool := NewPool(1)
		t.Cleanup(func() { _ = pool.Shutdown(context.Background()) })
		// A plain client dials anything, so only the check of the override keeps
		// the call away from a refused destination.
		exec := NewExecutor(ExecutorConfig{
			JWTSigningKey: testRunTokenKey, Pool: pool, Queue: &mockExecQueue{}, Store: store,
			PollInterval: time.Millisecond, HeartbeatInterval: time.Hour,
			HTTPClient: originalServer.Client(), AllowPrivateEndpoints: allowPrivate,
		})
		exec.execute(context.Background(), testRun(1))

		calls := store.statusUpdates()
		require.Len(t, calls, 1)
		require.Equal(t, domain.RunStateCompleted, calls[0].to)
		return overrideHits.Load(), originalHits.Load()
	}

	t.Run("SEC-096 a private override is used when the deployment allows private endpoints", func(t *testing.T) {
		t.Parallel()
		overridden, original := dispatch(t, true, func(overrideURL, _ string) string { return overrideURL })
		assert.EqualValues(t, 1, overridden)
		assert.Zero(t, original)
	})

	t.Run("SEC-097 a strict deployment ignores an override the guard refuses", func(t *testing.T) {
		t.Parallel()
		for name, override := range map[string]func(string, string) string{
			"loopback literal":       func(u, _ string) string { return u },
			"localhost":              func(u, _ string) string { return strings.Replace(u, "127.0.0.1", "localhost", 1) },
			"decimal address":        func(_, port string) string { return "http://2130706433:" + port },
			"disallowed public port": func(_, _ string) string { return "http://example.com:22" },
		} {
			t.Run(name, func(t *testing.T) {
				t.Parallel()
				overridden, original := dispatch(t, false, override)
				assert.Zero(t, overridden)
				assert.EqualValues(t, 1, original)
			})
		}
	})
}
