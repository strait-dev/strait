//go:build integration

package api

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/config"
	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
)

// newReplayAPI is the application role API whose store can encrypt, so that a
// response is kept for replay.
func newReplayAPI(t *testing.T) appRoleAPI {
	t.Helper()
	api := newAppRoleAPI(t)
	scoped := appRoleScopedPool(t, api.db)
	st := store.NewWithContextRouting(scoped)
	st.SetSecretEncryptionKey("0123456789abcdef0123456789abcdef")
	signingKey, err := store.DeriveAuditSigningKey("replay-api-secret")
	require.NoError(t, err)
	st.SetAuditSigningKey(signingKey)
	api.srv = NewServer(ServerDeps{
		Config: &config.Config{InternalSecret: "test-secret-value", JWTSigningKey: testJWTSigningKey},
		Store:  st,
		Queue:  newTriggerLimitPgQueQueue(t, api.db),
		TxPool: scoped,
	})
	closeOnCleanup(t, api.srv)
	return api
}

// TestIdempotencyKeyNamesTheResourceNotItsSpelling pins that a retry which
// writes the id of the path another way replays the stored response.
func TestIdempotencyKeyNamesTheResourceNotItsSpelling(t *testing.T) {
	ctx := context.Background()
	api := newReplayAPI(t)
	projectID := testutil.ID("replay-spelling")
	require.NoError(t, api.admin.CreateProject(ctx, &domain.Project{ID: projectID, OrgID: "org-replay-spelling", Name: "replay"}))
	job := testutil.MustCreateJob(t, ctx, api.admin, &testutil.JobOpts{ProjectID: &projectID})

	clone := func(segment string) *httptest.ResponseRecorder {
		req := httptest.NewRequestWithContext(ctx, http.MethodPost, "/v1/jobs/"+segment+"/clone",
			strings.NewReader(`{"name":"copy","slug":"copy"}`))
		req.Header.Set("X-Internal-Secret", "test-secret-value")
		req.Header.Set("X-Project-Id", projectID)
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Idempotency-Key", "clone-once")
		rec := httptest.NewRecorder()
		api.srv.ServeHTTP(rec, req)
		return rec
	}
	first := clone(job.ID)
	require.Equal(t, http.StatusCreated, first.Code, first.Body.String())

	for name, segment := range map[string]string{
		"upper case": strings.ToUpper(job.ID),
		"no hyphens": strings.ReplaceAll(job.ID, "-", ""),
		"braced":     "%7B" + job.ID + "%7D",
		"urn":        "urn:uuid:" + job.ID,
	} {
		t.Run("REST-257 "+name+" replays the stored response", func(t *testing.T) {
			rec := clone(segment)

			assert.Equal(t, http.StatusCreated, rec.Code, rec.Body.String())
			assert.Equal(t, "true", rec.Header().Get("Idempotency-Replayed"))
			assert.Equal(t, first.Body.String(), rec.Body.String())
			assert.Equal(t, 2, api.count(t, `SELECT count(*) FROM jobs WHERE project_id = $1`, projectID))
		})
	}
}

// TestProjectHeaderNamesTheProjectNotItsSpelling pins that the project a request
// names is compared as an id: with the id in its path, its query and its body.
func TestProjectHeaderNamesTheProjectNotItsSpelling(t *testing.T) {
	ctx := context.Background()
	// Rotating a signing key needs a store that holds the audit keys.
	api := newReplayAPI(t)
	projectID := testutil.ID("header-spelling")
	otherID := testutil.ID("header-spelling-other")
	for _, id := range []string{projectID, otherID} {
		require.NoError(t, api.admin.CreateProject(ctx, &domain.Project{ID: id, OrgID: "org-header-spelling", Name: "spelling"}))
	}
	upper := strings.ToUpper(projectID)

	routes := []struct {
		name, method, path, body string
		want                     int
	}{
		{"audit retention read", http.MethodGet, "/v1/projects/%s/audit/retention", "", http.StatusOK},
		{"audit retention write", http.MethodPut, "/v1/projects/%s/audit/retention", `{"days":400}`, http.StatusOK},
		{"audit export cap", http.MethodPut, "/v1/projects/%s/quotas/audit-export-cap", `{"row_cap":1000}`, http.StatusOK},
		{"audit signing key rotation", http.MethodPost, "/v1/projects/%s/audit/rotate-key", `{}`, http.StatusOK},
		{"audit deadletter query", http.MethodGet, "/v1/audit/deadletter?project_id=%s", "", http.StatusOK},
		// The server of this test has no pub/sub, which it says only after the
		// project of the path matched.
		{"activity stream", http.MethodGet, "/v1/projects/%s/activity/stream", "", http.StatusServiceUnavailable},
	}
	for _, route := range routes {
		for spelling, header := range map[string]string{"upper case": upper, "canonical": projectID} {
			for pathSpelling, segment := range map[string]string{"upper case": upper, "canonical": projectID} {
				t.Run("REST-262 "+route.name+", header "+spelling+", id "+pathSpelling, func(t *testing.T) {
					rec := api.internal(route.method, fmt.Sprintf(route.path, segment), header, route.body)

					assert.Equal(t, route.want, rec.Code, rec.Body.String())
				})
			}
		}
		t.Run("REST-262 "+route.name+" of another project", func(t *testing.T) {
			rec := api.internal(route.method, fmt.Sprintf(route.path, upper), strings.ToUpper(otherID), route.body)

			assert.Equal(t, http.StatusNotFound, rec.Code, rec.Body.String())
		})
	}

	for _, spelled := range []struct{ name, header, body, slug string }{
		{"as the header does", upper, upper, "spelled-alike"},
		{"in upper case", projectID, upper, "spelled-in-body"},
		{"canonically", upper, projectID, "spelled-in-header"},
	} {
		t.Run("REST-263 a body that names the project "+spelled.name, func(t *testing.T) {
			rec := api.internal(http.MethodPost, "/v1/jobs", spelled.header, batchJobItem(spelled.body, spelled.slug))

			assert.Equal(t, http.StatusCreated, rec.Code, rec.Body.String())
			assert.Equal(t, 1, api.count(t, `SELECT count(*) FROM jobs WHERE project_id = $1 AND slug = $2`, projectID, spelled.slug))
		})
	}
}
