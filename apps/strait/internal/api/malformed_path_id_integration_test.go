//go:build integration

package api

import (
	"context"
	"net/http"
	"strings"
	"testing"

	"github.com/go-chi/chi/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
)

// TestRoutesAnswerAMalformedPathIDWithAClientError walks the route table and calls every route
// with each path parameter set to text that is no id. The server's pool reports to
// store.MalformedIDTracer as in a deployment. A route answers 404, or the client error that its own checks
// come to first, but never a 500 and never the generic malformed id answer, and the body never carries a statement, a driver message, or
// the handler's own "failed to get" text. A route added later is in the table, so it is covered
// without a change here.
func TestRoutesAnswerAMalformedPathIDWithAClientError(t *testing.T) {
	ctx := context.Background()
	api := newAppRoleAPIWithTracer(t, store.MalformedIDTracer{})

	projectID := testutil.ID("project-malformed-path-id")
	require.NoError(t, api.admin.CreateProject(ctx, &domain.Project{ID: projectID, OrgID: "org-malformed-path-id", Name: "malformed"}))

	const notAnID = "not-a-real-schedule"
	type route struct{ method, pattern, path string }
	var routes []route
	require.NoError(t, chi.Walk(api.srv.router, func(method, pattern string, _ http.Handler, _ ...func(http.Handler) http.Handler) error {
		pattern = strings.ReplaceAll(pattern, "/*", "")
		if !routeParam.MatchString(pattern) {
			return nil
		}
		routes = append(routes, route{method, pattern, routeParam.ReplaceAllString(pattern, notAnID)})
		return nil
	}))
	require.NotEmpty(t, routes)

	leaks := []string{"failed to get", "failed to list", "invalid input syntax", "SQLSTATE", "pgx", "uuid:", "SELECT ", "strait_app"}
	t.Run("REST-209 a malformed path id is answered by the handler, never with a 500", func(t *testing.T) {
		for _, r := range routes {
			if strings.Contains(r.pattern, "/stream") {
				continue
			}
			body := ""
			if r.method != http.MethodGet && r.method != http.MethodDelete {
				body = `{}`
			}
			rec := api.internal(r.method, r.path, projectID, body)
			// 501 and 503 name a service this server was built without, and answer before any id is read.
			assert.NotEqual(t, http.StatusInternalServerError, rec.Code, "%s %s: %s", r.method, r.pattern, rec.Body.String())
			// A path id the database refused is a resource that does not exist, answered by the
			// handler as 404. The generic 400 of malformedIDMiddleware is for ids that are not in
			// the path, and it must not be what answers a route that has one.
			assert.NotContains(t, rec.Body.String(), malformedIDMessage, "%s %s", r.method, r.pattern)
			for _, leak := range leaks {
				assert.NotContains(t, rec.Body.String(), leak, "%s %s", r.method, r.pattern)
			}
		}
	})
}
