package main

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestStepCalls(t *testing.T) {
	t.Parallel()

	t.Run("LOAD-033 step calls are indexed by workflow run and step ref and others are counted", func(t *testing.T) {
		t.Parallel()

		ep, err := startEndpoint(true)
		require.NoError(t, err)
		t.Cleanup(func() { ep.close(t.Context()) })
		for runID, body := range map[string]string{
			"r1": `{"run":"chain0001","step":"s000","parent_outputs":{}}`,
			"r2": `{"run":"chain0001","step":"s001"}`,
			"r3": `not json`,
			"r4": `{"step":"s000"}`,
		} {
			req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, ep.url(0, "step"), strings.NewReader(body))
			require.NoError(t, err)
			req.Header.Set("X-Run-Id", runID)
			resp, err := http.DefaultClient.Do(req)
			require.NoError(t, err)
			require.NoError(t, resp.Body.Close())
		}
		e := &env{endpoint: ep}

		calls, unparsed := e.stepCalls()

		assert.Len(t, calls, 2)
		assert.Contains(t, calls, stepKey{Run: "chain0001", Step: "s000"})
		assert.Contains(t, calls, stepKey{Run: "chain0001", Step: "s001"})
		assert.Equal(t, 2, unparsed)
	})
}

func TestStepRefs(t *testing.T) {
	t.Parallel()

	t.Run("LOAD-033 refs sort in step order", func(t *testing.T) {
		t.Parallel()

		assert.Less(t, stepRef(9), stepRef(10))
		assert.Less(t, childRef(99), childRef(100))
	})
}

func TestStartWorkflowRuns(t *testing.T) {
	t.Parallel()

	t.Run("LOAD-033 a trigger the server sheds is repeated until it is accepted", func(t *testing.T) {
		t.Parallel()

		var mu sync.Mutex
		var requests int
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			// Every other request is refused, so each run is refused at least once.
			mu.Lock()
			requests++
			refuse := requests%2 == 1
			mu.Unlock()
			if refuse {
				http.Error(w, "database admission control throttled", http.StatusTooManyRequests)
				return
			}
			_, _ = w.Write([]byte(`{"id":"run"}`))
		}))
		t.Cleanup(srv.Close)

		e := &env{client: newClient([]string{srv.URL}, 4)}
		runs, failed, err := e.startWorkflowRuns(t.Context(), "p", "wf", "chain", 4)

		require.NoError(t, err)
		assert.Equal(t, 0, failed)
		assert.Len(t, runs, 4)
	})

	t.Run("LOAD-033 a trigger refused on every attempt is counted as failed", func(t *testing.T) {
		t.Parallel()

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			http.Error(w, "database admission control throttled", http.StatusTooManyRequests)
		}))
		t.Cleanup(srv.Close)

		e := &env{client: newClient([]string{srv.URL}, 4)}
		runs, failed, err := e.startWorkflowRuns(t.Context(), "p", "wf", "chain", 2)

		require.NoError(t, err)
		assert.Equal(t, 2, failed)
		assert.Empty(t, runs)
	})
}
