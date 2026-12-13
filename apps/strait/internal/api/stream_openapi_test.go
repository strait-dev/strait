package api

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The three streams of a run are in the API document as live SSE streams.
func TestREST356_OpenAPIDescribesTheRunStreams(t *testing.T) {
	t.Parallel()

	paths, ok := fetchOpenAPISpec(t)["paths"].(map[string]any)
	require.True(t, ok)

	for _, path := range []string{
		"/v1/runs/{runID}/stream",
		"/v1/runs/{runID}/stream/logs",
		"/v1/runs/{runID}/stream/chunks",
	} {
		item, ok := paths[path].(map[string]any)
		if !assert.True(t, ok, "path %s is not in the document", path) {
			continue
		}
		get, ok := item["get"].(map[string]any)
		require.True(t, ok, "path %s has no get", path)
		assert.Contains(t, get["description"], "SSE stream", "path %s", path)
		assert.NotContains(t, get["description"], "stored run streaming chunks", "path %s", path)
	}
}
