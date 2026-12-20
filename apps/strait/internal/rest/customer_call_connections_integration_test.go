//go:build integration

package rest

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/testutil"
)

// REST-530: a test call to a customer's address takes as long as the customer does, so it is made while no database
// connection is held. Otherwise as many slow addresses as the pool has connections stop the API.
func TestREST530_ATestCallHoldsNoDatabaseConnection(t *testing.T) {
	api := newAppRoleAPI(t)
	api.srv.config.AllowPrivateEndpoints = true
	projectID := newAppProject(t, api, "test-call")
	var held []int32
	customer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		held = append(held, api.pool.Stat().AcquiredConns())
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(customer.Close)
	job := testutil.MustCreateJob(t, t.Context(), api.admin, &testutil.JobOpts{ProjectID: &projectID, EndpointURL: &customer.URL})
	key, raw := newProjectKey(t, api, projectID, "test-call", "", domain.PermissionJobsWrite, domain.PermissionWebhooksWrite)
	// The first use of a key is written down in the background, which takes a connection of its own.
	require.Equal(t, http.StatusForbidden, api.bearer(http.MethodGet, "/v2/runs", raw, "").Code)
	require.Eventually(t, func() bool {
		return api.count(t, `SELECT count(*) FROM api_keys WHERE id = $1 AND last_used_at IS NOT NULL`, key.ID) == 1 &&
			api.pool.Stat().AcquiredConns() == 0
	}, 5*time.Second, 5*time.Millisecond)

	for _, tc := range []struct{ name, path, body string }{
		{"a job's endpoint", "/v2/jobs/" + job.ID + "/endpoint/verify", `{}`},
		{"a webhook", "/v2/webhook-subscriptions/test", `{"url":"` + customer.URL + `"}`},
	} {
		t.Run("REST-530 "+tc.name, func(t *testing.T) {
			held = nil
			rec := api.bearer(http.MethodPost, tc.path, raw, tc.body)
			require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
			require.Len(t, held, 1, "the customer was called: %s", rec.Body.String())
			assert.Zero(t, held[0], "connections held while the customer answers")
		})
	}
}

// REST-560: the check of a job's endpoint runs outside the request transaction, so its reads and its audit entry carry
// the project themselves. A job of another project is not found and its endpoint is not called, and a call that was made
// is audited, also when the job is deleted while the customer answers.
func TestREST560_AnEndpointCheckStaysInItsProject(t *testing.T) {
	api := newAppRoleAPI(t)
	api.srv.config.AllowPrivateEndpoints = true
	projectID, otherID := newAppProject(t, api, "check-own"), newAppProject(t, api, "check-other")
	calls, during := 0, func() {}
	customer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls++
		during()
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(customer.Close)
	_, raw := newProjectKey(t, api, projectID, "check-own", "", domain.PermissionJobsWrite)
	_, readOnly := newProjectKey(t, api, projectID, "check-read", "", domain.PermissionJobsRead)
	job := func(project string) string {
		return testutil.MustCreateJob(t, t.Context(), api.admin, &testutil.JobOpts{ProjectID: &project, EndpointURL: &customer.URL}).ID
	}
	audited := func(project, jobID string) int {
		return api.count(t, `SELECT count(*) FROM record_entries WHERE project_id = $1 AND subject_id = $2 AND action = $3`,
			project, jobID, domain.AuditActionEndpointVerified)
	}
	verify := func(key, jobID string) *httptest.ResponseRecorder {
		return api.bearer(http.MethodPost, "/v2/jobs/"+jobID+"/endpoint/verify", key, `{}`)
	}
	own, foreign := job(projectID), job(otherID)

	rec := verify(raw, foreign)
	assert.Equal(t, http.StatusNotFound, rec.Code, rec.Body.String())
	assert.Equal(t, http.StatusForbidden, verify(readOnly, own).Code)
	assert.Zero(t, calls, "a refused check calls nobody")
	assert.Zero(t, audited(projectID, foreign)+audited(otherID, foreign)+audited(projectID, own))

	rec = verify(raw, own)
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	assert.Equal(t, 1, calls)
	assert.Equal(t, 1, audited(projectID, own))

	during = func() {
		_, err := api.db.Pool.Exec(t.Context(), `DELETE FROM jobs WHERE id = $1`, own)
		assert.NoError(t, err)
	}
	rec = verify(raw, own)
	assert.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	assert.Equal(t, 2, audited(projectID, own), "the call was made, so it is in the record")
}
