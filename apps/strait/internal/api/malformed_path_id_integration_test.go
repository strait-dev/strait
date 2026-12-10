//go:build integration

package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/go-chi/chi/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/testutil"
)

// textPathParams are the path parameters that are text, not UUIDs: a key, a reference, an id the
// sign-in service or a worker chooses. Any other parameter of a route is a uuid key and answers 404
// for text that is no UUID. The sets of the workflow routes that are text keyed by a version are
// named by route, because a job version of the same parameter name is a UUID.
var textPathParams = []string{"eventKey", "prefix", "key", "stepRef", "orgID", "userID", "workerID", "fromVersionID", "toVersionID"}

func isTextPathParam(pattern, name string) bool {
	if name == "versionID" && strings.Contains(pattern, "/workflows/") {
		return true
	}
	return slices.Contains(textPathParams, name)
}

// TestRoutesAnswerAMalformedPathIDWith404 walks the route table and calls every route once per
// uuid path parameter, with that parameter set to text that is no UUID and every other parameter
// to an absent but well-formed id. The server's pool reports refusals as in a deployment. The
// answer is the route's own 404 "not found", sent before the handler runs: never a 500, never a 400,
// and a body that carries nothing of a statement or a driver. A route added later is in the table,
// so it is covered without a change here.
func TestRoutesAnswerAMalformedPathIDWith404(t *testing.T) {
	ctx := context.Background()
	api := newAppRoleAPI(t)

	projectID := testutil.ID("project-malformed-path-id")
	require.NoError(t, api.admin.CreateProject(ctx, &domain.Project{ID: projectID, OrgID: "org-malformed-path-id", Name: "malformed"}))

	const absent = "0190c7b2-0000-7000-8000-00000000dead"
	type route struct{ method, pattern string }
	var routes []route
	require.NoError(t, chi.Walk(api.srv.router, func(method, pattern string, _ http.Handler, _ ...func(http.Handler) http.Handler) error {
		pattern = strings.ReplaceAll(pattern, "/*", "")
		// Streams stay open, and the SDK routes answer to a run token before any path id is read.
		if strings.Contains(pattern, "/stream") || strings.HasPrefix(pattern, "/sdk/") {
			return nil
		}
		routes = append(routes, route{method, pattern})
		return nil
	}))
	require.NotEmpty(t, routes)

	leaks := []string{"failed to get", "failed to list", "invalid input syntax", "invalid byte sequence", "SQLSTATE", "pgx", "uuid:", "SELECT ", "strait_app", "invalid id: ids are UUIDs"}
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
		{"a UUID with a brace", "%7B" + absent + "%7D"},
		{"a UUID without hyphens", strings.ReplaceAll(absent, "-", "")},
		{"a long run", strings.Repeat("a", 4096)},
	}

	for _, v := range variants {
		t.Run("REST-209 a path id of "+v.name+" is 404 before the handler runs", func(t *testing.T) {
			for _, r := range routes {
				params := regexp.MustCompile(`\{(\w+)\}`).FindAllStringSubmatch(r.pattern, -1)
				for _, bad := range params {
					if isTextPathParam(r.pattern, bad[1]) {
						continue
					}
					path := regexp.MustCompile(`\{(\w+)\}`).ReplaceAllStringFunc(r.pattern, func(token string) string {
						name := strings.Trim(token, "{}")
						switch {
						case name == bad[1]:
							return v.segment
						case isTextPathParam(r.pattern, name):
							return "text"
						default:
							return absent
						}
					})
					body := ""
					if r.method != http.MethodGet && r.method != http.MethodDelete {
						body = `{}`
					}
					rec := api.internal(r.method, path, projectID, body)

					label := r.method + " " + r.pattern + " with " + bad[1]
					assert.Equal(t, http.StatusNotFound, rec.Code, "%s: %s", label, rec.Body.String())
					var answer struct {
						Error struct{ Message string }
					}
					if assert.NoError(t, json.Unmarshal(rec.Body.Bytes(), &answer), label) {
						assert.Equal(t, "not found", answer.Error.Message, "the router answers, not the handler: %s", label)
					}
					for _, leak := range leaks {
						assert.NotContains(t, rec.Body.String(), leak, label)
					}
				}
			}
		})
	}

	t.Run("REST-223 a text key is not refused as an id", func(t *testing.T) {
		for _, path := range []string{
			"/v1/events/" + url.PathEscape("order.created") + "/send",
			"/v1/workers/" + url.PathEscape("worker-1"),
		} {
			method := http.MethodGet
			if strings.HasSuffix(path, "/send") {
				method = http.MethodPost
			}
			rec := api.internal(method, path, projectID, `{}`)
			var answer struct {
				Error struct{ Message string }
			}
			_ = json.Unmarshal(rec.Body.Bytes(), &answer)
			assert.NotEqual(t, "not found", answer.Error.Message, "%s %s is answered by its handler, not refused as an id", method, path)
			assert.NotEqual(t, http.StatusInternalServerError, rec.Code, "%s %s: %s", method, path, rec.Body.String())
		}
	})
	// A write route that reads before it writes: the refused read aborts the
	// request transaction, so its error is the one that must be answered.
	t.Run("REST-225 text the database cannot store is a client error on a write route", func(t *testing.T) {
		rec := api.internal(http.MethodDelete, "/v1/members/a%00b", projectID, "")

		assert.Equal(t, http.StatusBadRequest, rec.Code, rec.Body.String())
		for _, leak := range leaks {
			assert.NotContains(t, rec.Body.String(), leak)
		}
	})
}
