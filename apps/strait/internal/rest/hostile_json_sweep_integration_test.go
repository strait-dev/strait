//go:build integration

package rest

import (
	"context"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"testing"

	"github.com/go-chi/chi/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/testutil"
)

// hostileJSONValues are JSON values a decoder takes and a store may not: each is put in the place of the fields
// a body of the workflow and pipeline routes most often carries, after the route's own fields, so it wins.
var hostileJSONValues = map[string]string{
	"deep nesting":         strings.Repeat("[", 10000) + strings.Repeat("]", 10000),
	"a number without end": "1e999999",
	"a number past int64":  "18446744073709551616",
	"negative zero":        "-0",
	"the escape of a NUL":  `"a\u0000b"`,
	"a NUL in a key":       `{"a\u0000":1}`,
	"half a surrogate":     `"\ud800"`,
	"a low surrogate":      `{"k":"\udc00"}`,
	"bytes not UTF-8":      "\"\xff\xfe\"",
	"a key twice":          `{"a":1,"a":{"a":2}}`,
}

// hostileFields are the names the hostile value is given in a body.
var hostileFields = []string{
	"payload", "input", "output", "name", "slug", "description", "reason", "metadata", "tags", "steps", "workflows",
	"input_schema", "retry", "code_version", "idempotency_key", "concurrency_key", "verdict", "reason_code", "comment",
}

// hostileBody is body with every name of fields set to value after its own fields.
func hostileBody(body, value string, fields []string) string {
	inner := strings.TrimSuffix(strings.TrimPrefix(strings.TrimSpace(body), "{"), "}")
	for _, name := range fields {
		if inner != "" {
			inner += ","
		}
		inner += `"` + name + `":` + value
	}
	return "{" + inner + "}"
}

// knownHostileFields is the names of hostileFields that the body of a route has, and that may hold a null: any other
// is refused for its name, before its value is read.
func (s *tenancySweep) knownHostileFields(t *testing.T, method, path, body string) []string {
	t.Helper()
	var known []string
	for _, name := range hostileFields {
		answer := s.send("internal", method, path, hostileBody(body, "null", []string{name}))
		if !strings.Contains(answer.message, fmt.Sprintf("has no field %q", name)) {
			known = append(known, name)
		}
	}
	return known
}

func hostileJSONRoute(method, pattern string) bool {
	if method != http.MethodPost && method != http.MethodPut && method != http.MethodPatch {
		return false
	}
	for _, prefix := range []string{
		"/v2/workflows", "/v2/runs", "/v2/pipelines", "/v2/settings",
		"/v2/pipeline-simulations", "/v2/pipeline-test-suites", "/v2/approvals", "/v2/approval-routes",
	} {
		if strings.HasPrefix(pattern, prefix) {
			return true
		}
	}
	return false
}

// TestHostileJSONOnWorkflowAndPipelineBodies sends every body route of workflows, workflow runs, pipelines,
// pipeline runs and approvals, on the caller's own objects, a body whose common fields hold a hostile JSON value,
// and the value as the whole body. Each is refused or taken, and none fails inside the server: a value the store
// cannot hold is refused with a 4xx, not a 500. The step routes of a call are fuzzed in internal/workflows.
func TestHostileJSONOnWorkflowAndPipelineBodies(t *testing.T) {
	s := newTenancySweep(t)
	// The seeded pipeline names a job with no version, so even a plain trigger of it fails; the trigger is sent to
	// a pipeline of one job made the way a client makes it.
	job := testutil.MustCreateJob(t, context.Background(), s.api.admin, &testutil.JobOpts{ProjectID: &s.mine})
	rec := s.api.internal(http.MethodPost, "/v2/pipelines", s.mine, `{"project_id":"`+s.mine+
		`","name":"hostile","slug":"hostile","steps":[{"step_ref":"work","step_type":"job","job_id":"`+job.ID+`"}]}`)
	require.Equal(t, http.StatusCreated, rec.Code, rec.Body.String())
	runnable := jsonField(t, rec.Body.String(), "id")
	type route struct{ method, pattern, path string }
	var routes []route
	require.NoError(t, chi.Walk(s.api.srv.router, func(method, pattern string, _ http.Handler, _ ...func(http.Handler) http.Handler) error {
		pattern = strings.TrimSuffix(strings.ReplaceAll(pattern, "/*", ""), "/")
		if !hostileJSONRoute(method, pattern) {
			return nil
		}
		path := tenancyParam.ReplaceAllStringFunc(pattern, func(token string) string {
			value := s.tenancyRoute(pattern, strings.Trim(token, "{}"), s.own, s.mine, s.myOrg)
			require.NotEmpty(t, value, "%s %s: no object of the caller for %s", method, pattern, token)
			return value
		})
		if pattern == "/v2/pipelines/{pipeline_id}/trigger" {
			path = "/v2/pipelines/" + runnable + "/trigger"
		}
		routes = append(routes, route{method, pattern, path + s.query(pattern)})
		return nil
	}))
	slices.SortFunc(routes, func(a, b route) int { return strings.Compare(a.method+a.pattern, b.method+b.pattern) })
	require.NotEmpty(t, routes)

	names := make([]string, 0, len(hostileJSONValues))
	for name := range hostileJSONValues {
		names = append(names, name)
	}
	slices.Sort(names)
	for _, r := range routes {
		t.Run("REST-013 REST-015 PROTO-035 "+r.method+" "+r.pattern+" answers hostile JSON without a server error", func(t *testing.T) {
			fields := s.knownHostileFields(t, r.method, r.path, s.body(r.method, r.pattern))
			for _, name := range names {
				value := hostileJSONValues[name]
				for i, body := range []string{hostileBody(s.body(r.method, r.pattern), value, fields), value} {
					answer := s.send("internal", r.method, r.path, body)
					assert.Less(t, answer.status, http.StatusInternalServerError, "%s (body %d): %s", name, i, answer)
				}
			}
		})
	}
}
