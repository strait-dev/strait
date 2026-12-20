//go:build integration

package rest

import (
	"context"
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
	dead := make([]string, 0, 3)
	for range 3 {
		dead = append(dead, testutil.MustCreateRun(t, ctx, api.admin, job, &testutil.RunOpts{Status: &deadLetter}).ID)
	}

	require.Equal(t, 3, api.replayAll(t, projectID, dead...).Replayed)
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

	again := api.replayAll(t, projectID, dead...)
	assert.Equal(t, 3, again.Skipped, "RUNS-486 there is no dead letter left to replay: %+v", again)
	assert.Equal(t, 3, api.count(t, `SELECT count(*) FROM runs WHERE replay_of_run_id IS NOT NULL`), "RUNS-486 no work is started twice")
}
