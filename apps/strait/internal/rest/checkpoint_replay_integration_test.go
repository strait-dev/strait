//go:build integration

package rest

import (
	"encoding/json"
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
)

// REST-538: a run is replayed from any checkpoint it still has, also when it saved more than a thousand after it.
func TestREST538_AReplayFromAnOldCheckpoint(t *testing.T) {
	api := newAppRoleAPI(t)
	projectID := newAppProject(t, api, "old-checkpoint")
	job := testutil.MustCreateJob(t, t.Context(), api.admin, &testutil.JobOpts{ProjectID: &projectID})
	completed := domain.RunStateCompleted
	run := testutil.MustCreateRun(t, t.Context(), api.admin, job, &testutil.RunOpts{Status: &completed})
	_, err := api.db.Pool.Exec(t.Context(), `
		INSERT INTO run_checkpoints (run_id, sequence, state)
		SELECT $1, n, jsonb_build_object('n', n) FROM generate_series(1, 1001) n`, run.ID)
	require.NoError(t, err)

	newest := api.internal(http.MethodPost, "/v2/runs/"+run.ID+"/replay", projectID, `{"from":"start","from_checkpoint":1001}`)
	require.Equal(t, http.StatusCreated, newest.Code, newest.Body.String())
	oldest := api.internal(http.MethodPost, "/v2/runs/"+run.ID+"/replay", projectID, `{"from":"start","from_checkpoint":1}`)
	assert.Equal(t, http.StatusCreated, oldest.Code, oldest.Body.String())
	var replayed Run
	require.NoError(t, json.Unmarshal(oldest.Body.Bytes(), &replayed))
	assert.JSONEq(t, `{"n":1}`, string(replayed.Payload))

	runs := func() int { return api.count(t, `SELECT count(*) FROM runs WHERE project_id = $1`, projectID) }
	before := runs()
	for _, absent := range []string{"1002", "99999999999"} {
		missing := api.internal(http.MethodPost, "/v2/runs/"+run.ID+"/replay", projectID, `{"from":"start","from_checkpoint":`+absent+`}`)
		assert.Equal(t, http.StatusNotFound, missing.Code, missing.Body.String())
	}
	assert.Equal(t, before, runs(), "a refused replay starts no run")

	other, err := store.NewProjectScope(newAppProject(t, api, "old-checkpoint-other"))
	require.NoError(t, err)
	_, err = api.admin.GetRunCheckpointBySequence(t.Context(), other, run.ID, 1)
	assert.ErrorIs(t, err, store.ErrCheckpointNotFound, "another project does not read it")
}
