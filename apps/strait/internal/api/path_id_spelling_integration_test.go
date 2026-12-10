//go:build integration

package api

import (
	"context"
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
