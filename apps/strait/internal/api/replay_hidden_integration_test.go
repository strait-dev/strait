//go:build integration

package api

import (
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/testutil"
)

// RUNS-496: a bulk replay of the dead letter queue that names no run leaves the hidden ones where they are.
func TestRUNS496_AReplayOfTheWholeQueueLeavesHiddenDeadLetters(t *testing.T) {
	api := newAppRoleAPI(t)
	projectID := newAppProject(t, api, "replay-hidden")
	job := testutil.MustCreateJob(t, t.Context(), api.admin, &testutil.JobOpts{ProjectID: &projectID})
	dead := domain.RunStateDeadLetter
	shown := testutil.MustCreateRun(t, t.Context(), api.admin, job, &testutil.RunOpts{Status: &dead})
	hidden := testutil.MustCreateRun(t, t.Context(), api.admin, job, &testutil.RunOpts{Status: &dead})
	_, err := api.db.Pool.Exec(t.Context(), `UPDATE runs SET visible_until = now() WHERE id = $1`, hidden.ID)
	require.NoError(t, err)

	rec := api.internal(http.MethodPost, "/v1/runs/bulk-dlq-replay", projectID, `{"project_id":"`+projectID+`"}`)
	require.Less(t, rec.Code, 300, rec.Body.String())

	replays := func(id string) int {
		return api.count(t, `SELECT count(*) FROM runs WHERE replay_of_run_id = $1`, id)
	}
	assert.Equal(t, 1, replays(shown.ID))
	assert.Zero(t, replays(hidden.ID))
	assert.Equal(t, 1, api.count(t, `SELECT count(*) FROM runs WHERE id = $1 AND state = 'dead_letter' AND visible_until IS NOT NULL`, hidden.ID))
}
