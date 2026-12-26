package main

import (
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestParsePath(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		path  string
		delay time.Duration
		tag   string
	}{
		{name: "delay and tag", path: "/delay/250/fast", delay: 250 * time.Millisecond, tag: "fast"},
		{name: "a tag with slashes keeps them", path: "/delay/0/a/b", tag: "a/b"},
		{name: "no tag", path: "/delay/10", delay: 10 * time.Millisecond},
		{name: "not a delay path", path: "/other/10/x"},
		{name: "a negative delay is none", path: "/delay/-5/x", tag: ""},
		{name: "a delay that is not a number is none", path: "/delay/abc/x"},
	}
	for _, tt := range tests {
		t.Run("LOAD-033 "+tt.name, func(t *testing.T) {
			t.Parallel()

			delay, tag := parsePath(tt.path)

			assert.Equal(t, tt.delay, delay)
			assert.Equal(t, tt.tag, tag)
		})
	}
}

func TestEndpointRecordsFirstCallPerRun(t *testing.T) {
	t.Parallel()

	t.Run("LOAD-033 a repeated run id is counted as a duplicate and keeps the first arrival", func(t *testing.T) {
		t.Parallel()

		ep, err := startEndpoint(true)
		require.NoError(t, err)
		t.Cleanup(func() { ep.close(t.Context()) })

		post := func(runID, body string) {
			req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, ep.url(0, "tag"), strings.NewReader(body))
			require.NoError(t, err)
			req.Header.Set("X-Run-Id", runID)
			resp, err := http.DefaultClient.Do(req)
			require.NoError(t, err)
			require.NoError(t, resp.Body.Close())
			assert.Equal(t, http.StatusOK, resp.StatusCode)
		}
		post("run-1", `{"n":1}`)
		first, ok := ep.arrival("run-1")
		require.True(t, ok)
		post("run-1", `{"n":2}`)
		post("run-2", `{"n":3}`)

		again, _ := ep.arrival("run-1")
		assert.Equal(t, first.Arrived, again.Arrived)
		assert.JSONEq(t, `{"n":1}`, again.Body)
		assert.Equal(t, "tag", again.Tag)
		assert.False(t, again.Answered.IsZero())
		assert.Equal(t, int64(1), ep.duplicates.Load())
		assert.Equal(t, int64(3), ep.total.Load())
		assert.Equal(t, 2, ep.arrived([]string{"run-1", "run-2", "run-3"}))
	})

	t.Run("LOAD-033 the answer waits for the delay in the path", func(t *testing.T) {
		t.Parallel()

		ep, err := startEndpoint(false)
		require.NoError(t, err)
		t.Cleanup(func() { ep.close(t.Context()) })

		req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, ep.url(120*time.Millisecond, "slow"), http.NoBody)
		require.NoError(t, err)
		req.Header.Set("X-Run-Id", "slow-1")
		began := time.Now()
		resp, err := http.DefaultClient.Do(req)
		require.NoError(t, err)
		require.NoError(t, resp.Body.Close())

		assert.GreaterOrEqual(t, time.Since(began), 120*time.Millisecond)
	})
}
