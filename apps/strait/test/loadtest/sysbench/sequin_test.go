package main

import (
	"encoding/json"
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestFakeSequin(t *testing.T) {
	t.Parallel()

	sequin, err := startFakeSequin()
	require.NoError(t, err)
	t.Cleanup(sequin.close)

	get := func(method, path string) (int, map[string]any) {
		req, err := http.NewRequestWithContext(t.Context(), method, sequin.URL+path, http.NoBody)
		require.NoError(t, err)
		resp, err := http.DefaultClient.Do(req)
		require.NoError(t, err)
		defer resp.Body.Close()
		var body map[string]any
		require.NoError(t, json.NewDecoder(resp.Body).Decode(&body))
		return resp.StatusCode, body
	}

	t.Run("LOAD-033 the service is healthy", func(t *testing.T) {
		t.Parallel()

		status, _ := get(http.MethodGet, "/health")

		assert.Equal(t, http.StatusOK, status)
	})

	t.Run("LOAD-033 the consumer is active and healthy", func(t *testing.T) {
		t.Parallel()

		status, body := get(http.MethodGet, "/api/sinks/"+sequinConsumer)

		assert.Equal(t, http.StatusOK, status)
		assert.Equal(t, "active", body["status"])
		assert.Equal(t, sequinConsumer, body["name"])
	})

	t.Run("LOAD-033 a receive returns no message", func(t *testing.T) {
		t.Parallel()

		status, body := get(http.MethodPost, "/api/http_pull_consumers/"+sequinConsumer+"/receive")

		assert.Equal(t, http.StatusOK, status)
		assert.Empty(t, body["data"])
	})

	t.Run("LOAD-033 the settings name the fake", func(t *testing.T) {
		t.Parallel()

		settings := sequin.settings()

		assert.Equal(t, sequin.URL, settings["SEQUIN_BASE_URL"])
		assert.Equal(t, sequinConsumer, settings["SEQUIN_CONSUMER_NAME"])
		assert.NotEmpty(t, settings["SEQUIN_API_TOKEN"])
	})
}
