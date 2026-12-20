//go:build integration

package rest

import (
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/testutil"
)

// REST-532: a bulk cancel with a status no run can have is refused. An answer of zero canceled runs would read as
// nothing left to cancel.
func TestREST532_ABulkCancelRefusesAnUnknownStatus(t *testing.T) {
	api := newAppRoleAPI(t)
	projectID := newAppProject(t, api, "bulk-status")
	job := testutil.MustCreateJob(t, t.Context(), api.admin, &testutil.JobOpts{ProjectID: &projectID})
	queued := domain.RunStateQueued
	testutil.MustCreateRun(t, t.Context(), api.admin, job, &testutil.RunOpts{Status: &queued})
	cancel := func(status string) int {
		return api.internal(http.MethodPost, "/v2/runs/bulk-cancel", projectID, `{"filter":{"job_id":"`+job.ID+`","status":"`+status+`"}}`).Code
	}

	assert.Equal(t, http.StatusBadRequest, cancel("qeued"))
	require.Equal(t, http.StatusOK, cancel("queued"))
	assert.Zero(t, api.count(t, `SELECT count(*) FROM runs WHERE definition_id = $1 AND state = 'queued'`, job.ID))
}
