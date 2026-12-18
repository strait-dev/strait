//go:build integration

package api

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
)

// A project keeps dead letters longer than finished runs, replays all of them, and retention passes over
// the replays before it replays all of them again.
func TestDeadLettersAreReplayedOnceAcrossRetention(t *testing.T) {
	ctx := context.Background()
	api := newDispatchAPI(t)
	projectID := testutil.ID("dlq-replay-retention")
	require.NoError(t, api.admin.CreateProject(ctx, &domain.Project{ID: projectID, OrgID: "org-dlq-replay", Name: "replay"}))
	job := testutil.MustCreateJob(t, ctx, api.admin, &testutil.JobOpts{ProjectID: &projectID})
	deadLetter := domain.RunStateDeadLetter
	for range 3 {
		testutil.MustCreateRun(t, ctx, api.admin, job, &testutil.RunOpts{Status: &deadLetter})
	}
	replayAll := func() (int, string) {
		rec := api.internal(http.MethodPost, "/v1/runs/bulk-dlq-replay", projectID, `{"project_id":"`+projectID+`"}`)
		return rec.Code, rec.Body.String()
	}

	code, body := replayAll()
	require.Equal(t, http.StatusOK, code, body)
	require.Equal(t, 3, api.count(t, `SELECT count(*) FROM runs WHERE replay_of_run_id IS NOT NULL`))
	_, err := api.db.Pool.Exec(ctx, `UPDATE runs SET
		state = CASE WHEN replay_of_run_id IS NULL THEN state ELSE 'completed' END,
		created_at = now() - interval '41 days', finished_at = now() - interval '40 days'`)
	require.NoError(t, err)

	scope, err := store.NewProjectScope(projectID)
	require.NoError(t, err)
	_, err = api.admin.DeleteRetainedRuns(ctx, scope, store.RunRetentionCutoffs{
		Finished: time.Now().AddDate(0, 0, -30), DeadLetter: time.Now().AddDate(0, 0, -90),
	}, 500)
	require.NoError(t, err)

	code, body = replayAll()
	assert.Equal(t, http.StatusConflict, code, "RUNS-486 there is no dead letter left to replay: %s", body)
	assert.Equal(t, 3, api.count(t, `SELECT count(*) FROM runs WHERE replay_of_run_id IS NOT NULL`), "RUNS-486 no work is started twice")
}
