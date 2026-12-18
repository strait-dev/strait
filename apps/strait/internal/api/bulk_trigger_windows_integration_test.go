//go:build integration

package api

import (
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/testutil"
)

// A bulk trigger makes one run for each item at once. The debounce and batch windows of the job are for single triggers.
func TestABulkTriggerDoesNotWaitForTheWindowsOfItsJob(t *testing.T) {
	for _, tc := range []struct{ name, window string }{
		{"REST-533 a debounce window", "debounce_window_secs = 60"},
		{"REST-534 a batch window", "batch_window_secs = 60, batch_max_size = 10"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			api := newAppRoleAPI(t)
			api.srv.config.MaxBulkTriggerItems = 500
			projectID := newAppProject(t, api, "bulk-window")
			job := testutil.MustCreateJob(t, t.Context(), api.admin, &testutil.JobOpts{ProjectID: &projectID})
			_, err := api.db.Pool.Exec(t.Context(), `UPDATE jobs SET `+tc.window+` WHERE id = $1`, job.ID)
			require.NoError(t, err)
			runs := func() int {
				return api.count(t, `SELECT count(*) FROM runs WHERE definition_id = $1 AND state = 'queued'`, job.ID)
			}

			single := api.internal(http.MethodPost, "/v1/jobs/"+job.ID+"/trigger", projectID, `{"payload":{"n":0}}`)
			require.Less(t, single.Code, http.StatusBadRequest, single.Body.String())
			require.Zero(t, runs(), "a single trigger waits for the window: %s", single.Body.String())

			rec := api.internal(http.MethodPost, "/v1/jobs/"+job.ID+"/trigger/bulk", projectID,
				`{"items":[{"payload":{"n":1}},{"payload":{"n":2}},{"payload":{"n":3}}]}`)
			require.Equal(t, http.StatusCreated, rec.Code, rec.Body.String())
			assert.Equal(t, 3, runs())
		})
	}
}
