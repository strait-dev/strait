//go:build integration

package rest

import (
	"context"
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/testutil"
)

func TestRunsCancelReasonIsRecorded(t *testing.T) {
	ctx := context.Background()
	api := newReplayAPI(t)
	projectID, otherID := testutil.ID("cancel-reason"), testutil.ID("cancel-reason-other")
	require.NoError(t, api.admin.CreateProject(ctx, &domain.Project{ID: projectID, OrgID: "org-cancel-reason", Name: "cancel"}))
	require.NoError(t, api.admin.CreateProject(ctx, &domain.Project{ID: otherID, OrgID: "org-cancel-reason", Name: "other"}))
	job := testutil.MustCreateJob(t, ctx, api.admin, &testutil.JobOpts{ProjectID: &projectID})
	queued := domain.RunStateQueued
	newRun := func() string {
		return testutil.MustCreateRun(t, ctx, api.admin, job, &testutil.RunOpts{Status: &queued}).ID
	}
	recorded := func(t *testing.T, runID string) (runError, eventReason string) {
		t.Helper()
		require.NoError(t, api.db.Pool.QueryRow(ctx, `
			SELECT r.error, e.data->>'reason' FROM runs r
			JOIN run_events e ON e.run_id = r.id AND e.type = 'state_changed' AND e.data->>'to' = 'canceled'
			WHERE r.id = $1`, runID).Scan(&runError, &eventReason))
		return runError, eventReason
	}

	t.Run("RUNS-158 the reason is stored on the run and on its timeline", func(t *testing.T) {
		runID := newRun()

		rec := api.internal(http.MethodPost, "/v2/runs/"+runID+"/cancel", projectID, `{"reason":"duplicate order"}`)

		require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
		runError, eventReason := recorded(t, runID)
		assert.Equal(t, "duplicate order", runError)
		assert.Equal(t, "duplicate order", eventReason)

		again := api.internal(http.MethodPost, "/v2/runs/"+runID+"/cancel", projectID, `{"reason":"another"}`)
		require.Equal(t, http.StatusOK, again.Code, again.Body.String())
		runError, eventReason = recorded(t, runID)
		assert.Equal(t, "duplicate order", runError, "a repeated cancel changes nothing")
		assert.Equal(t, "duplicate order", eventReason)
	})

	t.Run("RUNS-158 a cancel with no reason records the default text", func(t *testing.T) {
		runID := newRun()

		rec := api.internal(http.MethodPost, "/v2/runs/"+runID+"/cancel", projectID, "")

		require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
		runError, eventReason := recorded(t, runID)
		assert.Equal(t, "canceled by user", runError)
		assert.Equal(t, "canceled by user", eventReason)
	})

	t.Run("RUNS-158 a run of another project is not found and keeps no reason", func(t *testing.T) {
		runID := newRun()

		rec := api.internal(http.MethodPost, "/v2/runs/"+runID+"/cancel", otherID, `{"reason":"not mine"}`)

		require.Equal(t, http.StatusNotFound, rec.Code, rec.Body.String())
		assert.Equal(t, 1, api.count(t, `SELECT count(*) FROM runs WHERE id = $1 AND state = 'queued' AND error IS NULL`, runID))
		assert.Zero(t, api.count(t, `SELECT count(*) FROM run_events WHERE run_id = $1`, runID))
	})
}
