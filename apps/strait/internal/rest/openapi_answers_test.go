package rest

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/testutil"
)

// A client generator reads from the document what an answer that is not only JSON holds.
func TestREST593_OpenAPINamesTheContentTypesOfDownloadsAndExports(t *testing.T) {
	t.Parallel()
	paths := mustBe[map[string]any](t, fetchOpenAPISpec(t)["paths"])

	text := map[string]any{"schema": map[string]any{"type": "string"}}
	bytes := map[string]any{"application/octet-stream": map[string]any{"schema": map[string]any{
		"type": "string", "format": "binary", "contentMediaType": "application/octet-stream",
	}}}
	exported := func(others ...string) map[string]any {
		content := map[string]any{"application/json": map[string]any{"schema": map[string]any{}}}
		for _, other := range others {
			content[other] = text
		}
		return content
	}
	for path, tc := range map[string]struct {
		content map[string]any
		formats []any
	}{
		"/v2/runs/{run_id}/payload":                        {content: bytes},
		"/v2/runs/{run_id}/result":                         {content: bytes},
		"/v2/runs/{run_id}/values/{value_id}":              {content: bytes},
		"/v2/sdk/runs/{run_id}/values/{value_id}":          {content: bytes},
		"/v2/organizations/{organization_id}/usage-export": {map[string]any{"text/csv": text}, []any{"csv"}},
		"/v2/jobs/export":                                  {exported("application/x-ndjson"), []any{"json", "ndjson"}},
		"/v2/pipelines/export":                             {exported("application/x-ndjson"), []any{"json", "ndjson"}},
		"/v2/runs/export":                                  {exported("application/x-ndjson", "text/csv"), []any{"json", "ndjson", "csv"}},
		"/v2/audit-events/export":                          {exported("application/x-ndjson", "text/csv"), []any{"json", "ndjson", "csv"}},
	} {
		require.Contains(t, paths, path)
		get := mustBe[map[string]any](t, mustBe[map[string]any](t, paths[path])["get"])
		answer := mustBe[map[string]any](t, mustBe[map[string]any](t, get["responses"])["200"])
		assert.Equal(t, "OK", answer["description"], path)
		testutil.AssertEqual(t, answer["content"], any(tc.content))

		var formats []any
		for _, parameter := range mustBeOr(get["parameters"]) {
			if p := mustBe[map[string]any](t, parameter); p["name"] == "format" {
				formats = mustBe[[]any](t, mustBe[map[string]any](t, p["schema"])["enum"])
			}
		}
		assert.Equal(t, tc.formats, formats, path)
	}
}
