package docscheck

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The docs linter once read routes from Go source with a pattern, so naming a
// route with a constant made every page that documents it look wrong. The
// generated document lists what the server registers, however the code says it.
func TestTheDocsLintReadsRoutesFromTheGeneratedSpec(t *testing.T) {
	t.Parallel()

	t.Run("TOOL-160 the linter loads routes from openapi.json and no Go registration file", func(t *testing.T) {
		t.Parallel()
		lint := string(repoFile(t, "apps/docs/scripts/lint-docs.mjs"))
		assert.Contains(t, lint, `join(DOCS, "api-reference", "openapi.json")`)
		assert.NotContains(t, lint, "huma_registry.go")
		assert.NotContains(t, lint, "huma_operations.go")
	})

	t.Run("TOOL-160 the document holds routes that the code names with a constant or a helper", func(t *testing.T) {
		t.Parallel()
		var spec struct {
			Paths map[string]map[string]json.RawMessage `json:"paths"`
		}
		require.NoError(t, json.Unmarshal(repoFile(t, "apps/docs/api-reference/openapi.json"), &spec))
		for path, method := range map[string]string{
			"/v1/api-keys":                 "post",
			"/v1/jobs/{jobID}":             "patch",
			"/v1/runs/{runID}/stream":      "get",
			"/v1/events/{eventKey}/stream": "get",
		} {
			assert.Contains(t, spec.Paths[path], method, path)
		}
	})
}
