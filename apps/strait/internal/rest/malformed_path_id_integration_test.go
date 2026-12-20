//go:build integration

package rest

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/go-chi/chi/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
)

// TestRoutesAnswerAMalformedPathIDWith400 walks the route table, streams and the SDK plane
// included, and calls every route once per uuid path parameter, with that parameter set to text
// that is no UUID and every other parameter to an absent but well-formed id. The answer is the
// same 400 on every route, sent before the handler runs: never a 500, never a 404, and a body
// that carries nothing of a statement or a driver. The SDK plane answers 403 instead, because a
// run token is compared with the run id of the path before anything else reads it. A route added
// later is in the table, so it is covered without a change here.
func TestRoutesAnswerAMalformedPathIDWith400(t *testing.T) {
	ctx := context.Background()
	api := newAppRoleAPI(t)

	projectID := testutil.ID("project-malformed-path-id")
	require.NoError(t, api.admin.CreateProject(ctx, &domain.Project{ID: projectID, OrgID: "org-malformed-path-id", Name: "malformed"}))

	const absent = "0190c7b2-0000-7000-8000-00000000dead"
	type route struct{ method, pattern string }
	var routes []route
	require.NoError(t, chi.Walk(api.srv.router, func(method, pattern string, _ http.Handler, _ ...func(http.Handler) http.Handler) error {
		pattern = strings.ReplaceAll(pattern, "/*", "")
		routes = append(routes, route{method, pattern})
		return nil
	}))
	require.NotEmpty(t, routes)
	for _, plane := range []string{"/stream", "/v2/sdk/"} {
		require.True(t, slices.ContainsFunc(routes, func(r route) bool { return strings.Contains(r.pattern, plane) }), "the walk sees %s", plane)
	}
	runToken := generateRunToken(t, absent)

	leaks := []string{"failed to get", "failed to list", "invalid input syntax", "invalid byte sequence", "SQLSTATE", "pgx", "uuid:", "SELECT ", "strait_app"}
	// The variants cover text of every shape a client can put in a path segment.
	variants := []struct{ name, segment string }{
		{"a word", "not-a-real-schedule"},
		{"a NUL byte", "a%00b"},
		{"only a NUL byte", "%00"},
		{"a NUL byte after a UUID", absent + "%00"},
		{"bytes that are not UTF-8", "%ff%fe"},
		{"a multibyte character", "%C3%BCber"},
		{"an encoded slash", "a%2Fb"},
		{"dot segments", "%2e%2e"},
		{"a space", "a%20b"},
		{"a quote", "%27%20OR%20%271%27%3D%271"},
		{"a UUID with one brace", "%7B" + absent},
		{"a UUID short of one digit", absent[:len(absent)-1]},
		{"a UUID with one digit more", absent + "0"},
		{"a path traversal", "..%2F..%2Fetc%2Fpasswd"},
		{"another kind of id", "run_01jx0000000000000000000000"},
		{"a long run", strings.Repeat("a", 4096)},
	}

	for _, v := range variants {
		t.Run("REST-461 a path id of "+v.name+" is 400 before the handler runs", func(t *testing.T) {
			for _, r := range routes {
				params := regexp.MustCompile(`\{(\w+)\}`).FindAllStringSubmatch(r.pattern, -1)
				for _, bad := range params {
					if isTextPathParam(bad[1]) {
						continue
					}
					path := regexp.MustCompile(`\{(\w+)\}`).ReplaceAllStringFunc(r.pattern, func(token string) string {
						name := strings.Trim(token, "{}")
						switch {
						case name == bad[1]:
							return v.segment
						case isTextPathParam(name):
							return "text"
						default:
							return absent
						}
					})
					body := ""
					if r.method != http.MethodGet && r.method != http.MethodDelete {
						body = `{}`
					}
					label := r.method + " " + r.pattern + " with " + bad[1]
					status, message := http.StatusBadRequest, store.MalformedIDMessage
					var rec *httptest.ResponseRecorder
					if strings.HasPrefix(r.pattern, "/v2/sdk/") {
						// The token is checked before the path: a run id that is not the token's, then a run that is gone.
						status, message = http.StatusForbidden, "token does not match run ID"
						if bad[1] != pathParamRunID {
							status, message = http.StatusNotFound, "run not found"
						}
						req := httptest.NewRequestWithContext(ctx, r.method, path, strings.NewReader(body))
						req.Header.Set("Authorization", "Bearer "+runToken)
						req.Header.Set("Content-Type", "application/json")
						rec = httptest.NewRecorder()
						api.srv.ServeHTTP(rec, req)
					} else {
						rec = api.internal(r.method, path, projectID, body)
					}

					assert.Equal(t, status, rec.Code, "%s: %s", label, rec.Body.String())
					var answer struct {
						Error struct{ Message string }
					}
					if assert.NoError(t, json.Unmarshal(rec.Body.Bytes(), &answer), label) {
						assert.Equal(t, message, answer.Error.Message, "the router answers, not the handler: %s", label)
					}
					for _, leak := range leaks {
						assert.NotContains(t, rec.Body.String(), leak, label)
					}
				}
			}
		})
	}

	t.Run("REST-223 a text key is not refused as an id", func(t *testing.T) {
		for _, path := range []string{"/v2/members/user-1", "/v2/workers/" + url.PathEscape("worker-1")} {
			method := http.MethodGet
			if strings.HasPrefix(path, "/v2/members/") {
				method = http.MethodDelete
			}
			rec := api.internal(method, path, projectID, "")
			var answer struct {
				Error struct{ Message string }
			}
			_ = json.Unmarshal(rec.Body.Bytes(), &answer)
			assert.NotEqual(t, store.MalformedIDMessage, answer.Error.Message, "%s %s is answered by its handler, not refused as an id", method, path)
			assert.NotEqual(t, http.StatusInternalServerError, rec.Code, "%s %s: %s", method, path, rec.Body.String())
		}
	})
	// A write route that reads before it writes: the refused read aborts the
	// request transaction, so its error is the one that must be answered.
	t.Run("REST-225 text the database cannot store is a client error on a write route", func(t *testing.T) {
		rec := api.internal(http.MethodDelete, "/v2/members/a%00b", projectID, "")

		assert.Equal(t, http.StatusBadRequest, rec.Code, rec.Body.String())
		for _, leak := range leaks {
			assert.NotContains(t, rec.Body.String(), leak)
		}
	})
}

// TestRoutesTakeOnlyThePublicID pins that the id Strait gave names its row, and that a bare UUID in no spelling does, on
// a route with a permission check of its own and on a stream of them.
func TestRoutesTakeOnlyThePublicID(t *testing.T) {
	ctx := context.Background()
	api := newAppRoleAPI(t)

	projectID := testutil.ID("project-uuid-spellings")
	require.NoError(t, api.admin.CreateProject(ctx, &domain.Project{ID: projectID, OrgID: "org-uuid-spellings", Name: "spellings"}))
	job := testutil.MustCreateJob(t, ctx, api.admin, &testutil.JobOpts{ProjectID: &projectID})
	run := testutil.MustCreateRun(t, ctx, api.admin, job, nil)
	// The adapter of the other tests would give a bare UUID its prefix.
	get := func(path string) *httptest.ResponseRecorder {
		req := httptest.NewRequestWithContext(ctx, http.MethodGet, path, nil)
		req.Header.Set("X-Internal-Secret", "test-secret-value")
		req.Header.Set("X-Project-Id", public(domain.IDPrefixProject, projectID))
		rec := httptest.NewRecorder()
		api.srv.ServeHTTP(rec, req)
		return rec
	}
	rows := []struct{ path, id, publicID string }{
		{"/v2/jobs/", job.ID, public(domain.IDPrefixJob, job.ID)},
		{"/v2/runs/", run.ID, public(domain.IDPrefixRun, run.ID)},
		{"/v2/projects/", projectID, public(domain.IDPrefixProject, projectID)},
	}

	for _, row := range rows {
		rec := get(row.path + row.publicID)
		require.Equal(t, http.StatusOK, rec.Code, "%s: %s", row.path, rec.Body.String())
		var answer struct{ ID string }
		require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &answer), row.path)
		assert.Equal(t, row.publicID, answer.ID, row.path)
	}
	for name, spell := range map[string]func(string) string{
		"hyphenated": func(id string) string { return id },
		"upper case": strings.ToUpper,
		"no hyphens": func(id string) string { return strings.ReplaceAll(id, "-", "") },
		"braced":     func(id string) string { return "%7B" + id + "%7D" },
		"urn":        func(id string) string { return "urn:uuid:" + id },
	} {
		t.Run("REST-228 a "+name+" UUID is refused", func(t *testing.T) {
			for _, row := range rows {
				rec := get(row.path + spell(row.id))
				assert.Equal(t, http.StatusBadRequest, rec.Code, "%s: %s", row.path, rec.Body.String())
				assert.Contains(t, rec.Body.String(), store.MalformedIDMessage, row.path)
			}
		})
	}
}
