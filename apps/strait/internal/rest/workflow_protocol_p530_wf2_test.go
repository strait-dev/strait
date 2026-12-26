package rest

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// schemaProperties returns the names of the properties of a protocol schema, and those it requires.
func schemaProperties(t *testing.T, name string) (properties, required []string) {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join("..", "..", "protocol", "workflow", "v1", "schemas", name+".json"))
	require.NoError(t, err)
	var doc struct {
		Properties map[string]json.RawMessage `json:"properties"`
		Required   []string                   `json:"required"`
	}
	require.NoError(t, json.Unmarshal(raw, &doc))
	for key := range doc.Properties {
		properties = append(properties, key)
	}
	slices.Sort(properties)
	return properties, doc.Required
}

// openAPIProperties follows $ref in the OpenAPI document and returns the property names of the schema at ref.
func openAPIProperties(t *testing.T, spec map[string]any, node any) []string {
	t.Helper()
	for range 8 {
		fields, ok := node.(map[string]any)
		require.True(t, ok, "%v", node)
		ref, isRef := fields["$ref"].(string)
		if !isRef {
			props, _ := fields["properties"].(map[string]any)
			names := make([]string, 0, len(props))
			for name := range props {
				names = append(names, name)
			}
			slices.Sort(names)
			return names
		}
		node = spec
		for part := range strings.SplitSeq(strings.TrimPrefix(ref, "#/"), "/") {
			next, ok := node.(map[string]any)
			require.True(t, ok, ref)
			node = next[part]
		}
	}
	require.Fail(t, "too many references")
	return nil
}

// WFL-231: the OpenAPI document that the server serves describes the step routes with the fields of the schemas of
// protocol 1.0: the save request, its answer and a page of steps.
func TestWorkflowProtocol_WFL231_TheOpenAPIDocumentNamesTheFieldsOfTheSchemas(t *testing.T) {
	t.Parallel()
	srv := newTestServer(t, &APIStoreMock{}, &mockQueue{}, nil)
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/reference/openapi.json", nil))
	require.Equal(t, http.StatusOK, w.Code)
	var spec map[string]any
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &spec))

	path := func(method string) map[string]any {
		t.Helper()
		paths, _ := spec["paths"].(map[string]any)
		route, _ := paths["/v2/sdk/runs/{run_id}/steps"].(map[string]any)
		op, ok := route[method].(map[string]any)
		require.True(t, ok, "the OpenAPI document has no %s of the step route", method)
		return op
	}
	body := func(op map[string]any, where ...string) any {
		t.Helper()
		var node any = op
		for _, key := range where {
			next, ok := node.(map[string]any)
			require.True(t, ok, "%v", where)
			node = next[key]
		}
		return node
	}

	save := path("post")
	want, _ := schemaProperties(t, "save-request")
	got := openAPIProperties(t, spec, body(save, "requestBody", "content", "application/json", "schema"))
	assert.Subset(t, got, want, "the save request names every field of save-request.json")

	want, _ = schemaProperties(t, "save-reply")
	got = openAPIProperties(t, spec, body(save, "responses", "200", "content", "application/json", "schema"))
	assert.Subset(t, got, want, "the answer to a save names every field of save-reply.json")

	want, _ = schemaProperties(t, "steps-page")
	got = openAPIProperties(t, spec, body(path("get"), "responses", "200", "content", "application/json", "schema"))
	assert.Subset(t, got, want, "a page of steps names every field of steps-page.json")
}

// WFL-231: the messages of a worker that runs workflows (proto/worker/v1/worker.proto) carry the fields of the call
// of protocol 1.0 under the same names.
func TestWorkflowProtocol_WFL231_TheWorkerProtoCarriesTheFieldsOfTheCall(t *testing.T) {
	t.Parallel()
	raw, err := os.ReadFile(filepath.Join("..", "..", "proto", "worker", "v1", "worker.proto"))
	require.NoError(t, err)
	block := regexp.MustCompile(`(?s)message WorkflowCall \{(.*?)\n\}`).FindSubmatch(raw)
	require.NotNil(t, block, "worker.proto has no message WorkflowCall")
	matches := regexp.MustCompile(`(?m)^\s*(?:repeated\s+)?\w+\s+(\w+)\s*=\s*\d+;`).FindAllSubmatch(block[1], -1)
	fields := make([]string, 0, len(matches))
	for _, m := range matches {
		fields = append(fields, string(m[1]))
	}
	require.NotEmpty(t, fields)
	call, _ := schemaProperties(t, "call")
	for _, field := range fields {
		assert.Contains(t, call, field, "the field %s of WorkflowCall is a field of call.json", field)
	}
	// Each field the call carries besides the assignment that the worker already has.
	for _, field := range []string{"workflow", "code_version", "budget_ms", "journal", "steps", "next", "seen", "limits", "cleanup"} {
		assert.Contains(t, fields, field, "WorkflowCall has the field %s of call.json", field)
	}
}
