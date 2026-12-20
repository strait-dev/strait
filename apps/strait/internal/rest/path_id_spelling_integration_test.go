//go:build integration

package rest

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
	withRunControls(t, api.srv)
	return api
}

// TestIdempotencyKeyOfAPathWithAnID pins that a retry replays the stored
// response, and that a bare UUID in the path reaches neither it nor the job.
func TestIdempotencyKeyOfAPathWithAnID(t *testing.T) {
	ctx := context.Background()
	api := newReplayAPI(t)
	projectID := testutil.ID("replay-spelling")
	require.NoError(t, api.admin.CreateProject(ctx, &domain.Project{ID: projectID, OrgID: "org-replay-spelling", Name: "replay"}))
	job := testutil.MustCreateJob(t, ctx, api.admin, &testutil.JobOpts{ProjectID: &projectID})

	clone := func(segment string) *httptest.ResponseRecorder {
		req := httptest.NewRequestWithContext(ctx, http.MethodPost, "/v2/jobs/"+segment+"/clone",
			strings.NewReader(`{"name":"copy","slug":"copy"}`))
		req.Header.Set("X-Internal-Secret", "test-secret-value")
		req.Header.Set("X-Project-Id", projectID)
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Idempotency-Key", "clone-once")
		rec := httptest.NewRecorder()
		api.srv.ServeHTTP(rec, req)
		return rec
	}
	id := public(domain.IDPrefixJob, job.ID)
	first := clone(id)
	require.Equal(t, http.StatusCreated, first.Code, first.Body.String())
	again := clone(id)
	assert.Equal(t, http.StatusCreated, again.Code, again.Body.String())
	assert.Equal(t, "true", again.Header().Get("Idempotency-Replayed"))
	assert.Equal(t, first.Body.String(), again.Body.String())

	for name, segment := range map[string]string{
		"canonical":  job.ID,
		"upper case": strings.ToUpper(job.ID),
		"no hyphens": strings.ReplaceAll(job.ID, "-", ""),
		"braced":     "%7B" + job.ID + "%7D",
		"urn":        "urn:uuid:" + job.ID,
	} {
		t.Run("REST-257 "+name+" is refused", func(t *testing.T) {
			rec := clone(segment)

			assert.Equal(t, http.StatusBadRequest, rec.Code, rec.Body.String())
			assert.Empty(t, rec.Header().Get("Idempotency-Replayed"))
			assert.Equal(t, 2, api.count(t, `SELECT count(*) FROM jobs WHERE project_id = $1`, projectID))
		})
	}
}

// TestProjectHeaderIsTheProjectOfTheRequest pins that the project of the header is
// held against the one in the path, the query and the body.
func TestProjectHeaderIsTheProjectOfTheRequest(t *testing.T) {
	ctx := context.Background()
	// Rotating a signing key needs a store that holds the audit keys.
	api := newReplayAPI(t)
	projectID := testutil.ID("header-project")
	otherID := testutil.ID("header-project-other")
	for _, id := range []string{projectID, otherID} {
		require.NoError(t, api.admin.CreateProject(ctx, &domain.Project{ID: id, OrgID: "org-header-project", Name: "header"}))
	}

	routes := []struct {
		name, method, path, body string
		want                     int
	}{
		{"audit export cap", http.MethodPatch, "/v2/instance/projects/%s/audit-export-cap", `{"row_cap":1000}`, http.StatusOK},
		{"audit signing key rotation", http.MethodPost, "/v2/instance/projects/%s/rotate-audit-key", `{}`, http.StatusOK},
		{"audit deadletter query", http.MethodGet, "/v2/instance/audit-dead-letters?project_id=%s", "", http.StatusOK},
	}
	for _, route := range routes {
		t.Run("REST-272 "+route.name, func(t *testing.T) {
			rec := api.internal(route.method, fmt.Sprintf(route.path, projectID), projectID, route.body)
			assert.Equal(t, route.want, rec.Code, rec.Body.String())
		})
		t.Run("REST-272 "+route.name+" of another project", func(t *testing.T) {
			rec := api.internal(route.method, fmt.Sprintf(route.path, projectID), otherID, route.body)
			assert.Equal(t, http.StatusNotFound, rec.Code, rec.Body.String())
		})
	}

	t.Run("REST-273 a body that names the project of the header", func(t *testing.T) {
		rec := api.internal(http.MethodPost, "/v2/jobs", projectID, batchJobItem(projectID, "in-the-body"))

		assert.Equal(t, http.StatusCreated, rec.Code, rec.Body.String())
		assert.Equal(t, 1, api.count(t, `SELECT count(*) FROM jobs WHERE project_id = $1 AND slug = 'in-the-body'`, projectID))
	})
}
