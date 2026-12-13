//go:build integration

package api

import (
	"context"
	"encoding/json"
	"net/http"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/testutil"
)

// A worker knows a run by its public id only, so every route that takes a list of runs takes that id
// beside the UUID and names the run in its answer as the caller did.
func TestBulkRunRoutesTakePublicRunIDs(t *testing.T) {
	ctx := context.Background()
	api := newDispatchAPI(t)
	projectID, foreignID := newAppProject(t, api, "public-run-ids"), newAppProject(t, api, "public-run-ids-other")
	job := testutil.MustCreateJob(t, ctx, api.admin, &testutil.JobOpts{ProjectID: &projectID})
	foreignJob := testutil.MustCreateJob(t, ctx, api.admin, &testutil.JobOpts{ProjectID: &foreignID})
	newRun := func(job *domain.Job, state domain.RunStateName) string {
		return testutil.MustCreateRun(t, ctx, api.admin, job, &testutil.RunOpts{Status: &state}).ID
	}
	stateOf := func(runID string) (state string) {
		require.NoError(t, api.db.Pool.QueryRow(ctx, `SELECT state FROM runs WHERE id = $1`, runID).Scan(&state))
		return state
	}
	replaysOf := func(runID string) int {
		return api.count(t, `SELECT count(*) FROM runs WHERE replay_of_run_id = $1`, runID)
	}
	post := func(path string, wantStatus int, runIDs []string, answer any) {
		t.Helper()
		body, err := json.Marshal(map[string][]string{"run_ids": runIDs})
		require.NoError(t, err)
		rec := api.internal(http.MethodPost, path, projectID, string(body))
		require.Equal(t, wantStatus, rec.Code, rec.Body.String())
		if answer != nil {
			require.NoError(t, json.Unmarshal(rec.Body.Bytes(), answer), rec.Body.String())
		}
	}

	t.Run("REST-492 bulk cancel", func(t *testing.T) {
		named, byUUID := newRun(job, domain.RunStateQueued), newRun(job, domain.RunStateQueued)
		finished, foreign := newRun(job, domain.RunStateCompleted), newRun(foreignJob, domain.RunStateQueued)
		unknown := publicRunID(t, uuid.Must(uuid.NewV7()).String())

		var answer BulkCancelResponse
		post("/v1/runs/bulk-cancel", http.StatusOK,
			[]string{publicRunID(t, named), byUUID, publicRunID(t, finished), publicRunID(t, foreign), unknown}, &answer)

		assert.ElementsMatch(t, []BulkCancelResult{
			{ID: publicRunID(t, named), Status: "canceled"},
			{ID: byUUID, Status: "canceled"},
			{ID: publicRunID(t, finished), Status: "skipped", Error: "run is already completed"},
			{ID: publicRunID(t, foreign), Status: "failed", Error: "run not found"},
			{ID: unknown, Status: "failed", Error: "run not found"},
		}, answer.Results)
		assert.Equal(t, "canceled", stateOf(named))
		assert.Equal(t, "queued", stateOf(foreign), "a run of another project is not touched")
	})

	t.Run("REST-492 bulk cancel of one run in both forms", func(t *testing.T) {
		run := newRun(job, domain.RunStateQueued)

		var answer BulkCancelResponse
		post("/v1/runs/bulk-cancel", http.StatusOK, []string{publicRunID(t, run), run}, &answer)

		assert.Equal(t, []BulkCancelResult{{ID: publicRunID(t, run), Status: "canceled"}, {ID: run, Status: "canceled"}}, answer.Results)
	})

	t.Run("REST-493 bulk replay", func(t *testing.T) {
		named, byUUID := newRun(job, domain.RunStateFailed), newRun(job, domain.RunStateFailed)
		queued, foreign := newRun(job, domain.RunStateQueued), newRun(foreignJob, domain.RunStateFailed)
		sent := []string{publicRunID(t, named), byUUID, publicRunID(t, queued), publicRunID(t, foreign)}

		answer := api.replay(t, "/v1/runs/bulk-replay", projectID, "run_ids", sent...)

		for i, want := range []string{"replayed", "replayed", "skipped", "failed"} {
			assert.Equal(t, want, answer.Results[i].Status, answer.Results[i].Error)
			assert.Equal(t, sent[i], answer.Results[i].OriginalRunID)
		}
		assert.Equal(t, 1, replaysOf(named))
		assert.Equal(t, 1, replaysOf(byUUID))
		assert.Zero(t, replaysOf(foreign), "a run of another project is not replayed")
	})

	t.Run("REST-494 bulk dead letter replay", func(t *testing.T) {
		named, byUUID := newRun(job, domain.RunStateDeadLetter), newRun(job, domain.RunStateDeadLetter)
		completed := newRun(job, domain.RunStateCompleted)

		var answer struct {
			Count   int      `json:"count"`
			Skipped []string `json:"skipped"`
		}
		post("/v1/runs/bulk-dlq-replay", http.StatusOK, []string{publicRunID(t, named), byUUID, publicRunID(t, completed)}, &answer)

		assert.Equal(t, 2, answer.Count)
		assert.Equal(t, []string{publicRunID(t, completed)}, answer.Skipped)
		assert.Equal(t, 1, replaysOf(named))
		assert.Equal(t, 1, replaysOf(byUUID))
	})

	t.Run("REST-494 bulk dead letter replay of a run of another project", func(t *testing.T) {
		own, foreign := newRun(job, domain.RunStateDeadLetter), newRun(foreignJob, domain.RunStateDeadLetter)

		post("/v1/runs/bulk-dlq-replay", http.StatusNotFound, []string{publicRunID(t, own), publicRunID(t, foreign)}, nil)

		assert.Zero(t, replaysOf(own))
		assert.Zero(t, replaysOf(foreign))
	})

	t.Run("REST-495 the public id of something else is refused before anything runs", func(t *testing.T) {
		run := newRun(job, domain.RunStateFailed)
		jobID, err := domain.EncodeID(domain.IDPrefixJob, uuid.MustParse(job.ID))
		require.NoError(t, err)

		for _, path := range []string{"/v1/runs/bulk-cancel", "/v1/runs/bulk-replay", "/v1/runs/bulk-dlq-replay"} {
			post(path, http.StatusBadRequest, []string{publicRunID(t, run), jobID}, nil)
		}
		assert.Zero(t, replaysOf(run))
	})
}
