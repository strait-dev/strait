package main

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/dispatch"
)

func TestPathCalls(t *testing.T) {
	t.Parallel()

	t.Run("LOAD-033 a refused call is neither a latency nor a failure", func(t *testing.T) {
		t.Parallel()

		calls := &pathCalls{}
		calls.add(http.StatusOK, 4*time.Millisecond)
		calls.add(http.StatusTooManyRequests, time.Millisecond)
		calls.add(http.StatusInternalServerError, time.Millisecond)
		calls.add(0, time.Millisecond)

		res := &result{}
		calls.fill(res, "read_run")

		assert.Equal(t, 1, res.Latencies["read_run"].N)
		assert.InDelta(t, 4, res.Latencies["read_run"].P99, 0.001)
		assert.InDelta(t, 1, res.Values["read_run_refused"], 0)
		assert.InDelta(t, 2, res.Values["read_run_failed"], 0)
	})
}

func TestRecentIDs(t *testing.T) {
	t.Parallel()

	t.Run("LOAD-033 reads go round the last runs only", func(t *testing.T) {
		t.Parallel()

		recent := &recentIDs{}
		assert.Empty(t, recent.at(3))
		recent.add("first")
		assert.Equal(t, "first", recent.at(3))
		for range recentRuns {
			recent.add("later")
		}
		for i := range recentRuns {
			require.Equal(t, "later", recent.at(i))
		}
	})
}

func TestRunCallbacks(t *testing.T) {
	t.Parallel()

	t.Run("LOAD-033 a run of a calling job beats, checkpoints and completes with its own token before its call is answered", func(t *testing.T) {
		t.Parallel()

		var asked []string
		api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			asked = append(asked, r.URL.Path+" "+r.Header.Get("Authorization"))
			w.WriteHeader(http.StatusOK)
		}))
		defer api.Close()
		customer := &endpoint{calls: map[string]*call{}}
		customer.callbacks.Store(&runCallbacks{client: newClient([]string{api.URL}, 1)})

		for _, path := range []string{"/delay/0/" + callbackTag, "/delay/0/fast"} {
			req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, path, http.NoBody)
			req.Header.Set("X-Run-Id", "run-of-"+path)
			req.Header.Set(dispatch.HeaderRunToken, "token")
			customer.ServeHTTP(httptest.NewRecorder(), req)
		}

		run := "/sdk/v1/runs/run-of-/delay/0/" + callbackTag
		assert.Equal(t, []string{run + "/heartbeat Bearer token", run + "/checkpoint Bearer token", run + "/complete Bearer token"}, asked)
	})
}
