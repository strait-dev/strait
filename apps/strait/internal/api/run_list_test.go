package api

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// REST-189: every route that lists runs documents summaries, without the fields only the
// run detail returns.
func TestOpenAPIRunListsReturnSummaries_REST189(t *testing.T) {
	t.Parallel()
	srv := newTestServer(t, &APIStoreMock{}, &mockQueue{}, nil)
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/reference/openapi.json", nil))
	require.Equal(t, http.StatusOK, w.Code)

	type schema struct {
		Ref        string                     `json:"$ref"`
		Properties map[string]json.RawMessage `json:"properties"`
	}
	var spec struct {
		Paths map[string]map[string]struct {
			Responses map[string]struct {
				Content map[string]struct {
					Schema schema `json:"schema"`
				} `json:"content"`
			} `json:"responses"`
		} `json:"paths"`
		Components struct {
			Schemas map[string]schema `json:"schemas"`
		} `json:"components"`
	}
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &spec))

	for _, path := range []string{
		"/v1/runs", "/v1/runs/dlq", "/v1/runs/{runID}/children", "/v1/runs/{runID}/lineage", "/v1/admin/dlq",
		"/v1/organizations/{orgID}/runs",
	} {
		assert.Equal(t, "#/components/schemas/RunListResponse",
			spec.Paths[path]["get"].Responses["200"].Content["application/json"].Schema.Ref, path)
	}

	var data struct {
		Items schema `json:"items"`
	}
	require.NoError(t, json.Unmarshal(spec.Components.Schemas["RunListResponse"].Properties["data"], &data))
	summary := data.Items.Properties
	for _, field := range []string{"id", "job_id", "status", "attempt", "metadata", "tags", "error", "created_at"} {
		assert.Contains(t, summary, field)
	}
	for _, field := range []string{"payload", "result", "execution_trace"} {
		assert.NotContains(t, summary, field)
		assert.Contains(t, spec.Components.Schemas["JobRun"].Properties, field, "the run detail keeps it")
	}
}
