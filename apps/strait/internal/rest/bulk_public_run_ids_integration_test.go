//go:build integration

package rest

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/samber/lo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/publicid"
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
		body, err := json.Marshal(lo.Assign(map[string]any{"run_ids": runIDs},
			lo.Ternary(strings.HasSuffix(path, "bulk-replay"), map[string]any{"from": "start"}, nil)))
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
		unknown := public(domain.IDPrefixRun, uuid.Must(uuid.NewV7()).String())

		var answer BulkCancelResponse
		post("/v2/runs/bulk-cancel", http.StatusOK,
			[]string{public(domain.IDPrefixRun, named), byUUID, public(domain.IDPrefixRun, finished), public(domain.IDPrefixRun, foreign), unknown}, &answer)

		missing := &BulkItemError{Code: ErrorCodeNotFound, Message: "run not found"}
		ended := answer.Results[2].Error
		require.NotNil(t, ended)
		assert.Equal(t, ErrorCodeInvalidRunStatus, ended.Code)
		assert.ElementsMatch(t, []BulkCancelResult{
			{RunID: named, Status: "canceled", Kind: domain.RunKindJob, From: domain.RunStateQueued},
			{RunID: byUUID, Status: "canceled", Kind: domain.RunKindJob, From: domain.RunStateQueued},
			{RunID: finished, Status: "skipped", Kind: domain.RunKindJob, From: domain.RunStateCompleted, Error: ended},
			{RunID: foreign, Status: "failed", Error: missing},
			{RunID: publicid.UUID(unknown), Status: "failed", Error: missing},
		}, answer.Results)
		assert.Equal(t, "canceled", stateOf(named))
		assert.Equal(t, "queued", stateOf(foreign), "a run of another project is not touched")
	})

	t.Run("REST-492 bulk cancel of one run twice", func(t *testing.T) {
		run := newRun(job, domain.RunStateQueued)

		var answer BulkCancelResponse
		post("/v2/runs/bulk-cancel", http.StatusOK, []string{public(domain.IDPrefixRun, run), run}, &answer)

		assert.Equal(t, []BulkCancelResult{{RunID: run, Status: "canceled", Kind: domain.RunKindJob, From: domain.RunStateQueued}, {RunID: run, Status: "skipped", Kind: domain.RunKindJob, From: domain.RunStateQueued}}, answer.Results)
	})

	t.Run("REST-493 bulk replay", func(t *testing.T) {
		named, byUUID := newRun(job, domain.RunStateFailed), newRun(job, domain.RunStateFailed)
		queued, foreign := newRun(job, domain.RunStateQueued), newRun(foreignJob, domain.RunStateFailed)
		sent := []string{public(domain.IDPrefixRun, named), byUUID, public(domain.IDPrefixRun, queued), public(domain.IDPrefixRun, foreign)}

		answer := api.replayAll(t, projectID, sent...)

		for i, want := range []string{"replayed", "replayed", "skipped", "failed"} {
			assert.Equal(t, want, answer.Results[i].Status, answer.Results[i].Error)
			assert.Equal(t, publicid.UUID(sent[i]), answer.Results[i].RunID)
		}
		assert.Equal(t, 1, replaysOf(named))
		assert.Equal(t, 1, replaysOf(byUUID))
		assert.Zero(t, replaysOf(foreign), "a run of another project is not replayed")
	})

	t.Run("REST-494 bulk dead letter replay", func(t *testing.T) {
		named, byUUID := newRun(job, domain.RunStateDeadLetter), newRun(job, domain.RunStateDeadLetter)
		completed := newRun(job, domain.RunStateCompleted)

		answer := api.replayAll(t, projectID, public(domain.IDPrefixRun, named), byUUID, public(domain.IDPrefixRun, completed))

		assert.Equal(t, 3, answer.Replayed, "a run that completed is replayed beside dead letters: %+v", answer)
		assert.Equal(t, 1, replaysOf(named))
		assert.Equal(t, 1, replaysOf(byUUID))
	})

	t.Run("REST-494 bulk dead letter replay of a run of another project", func(t *testing.T) {
		own, foreign := newRun(job, domain.RunStateDeadLetter), newRun(foreignJob, domain.RunStateDeadLetter)

		answer := api.replayAll(t, projectID, public(domain.IDPrefixRun, own), public(domain.IDPrefixRun, foreign))

		assert.Equal(t, "failed", answer.Results[1].Status)
		assert.Equal(t, "run not found", answer.Results[1].Error.Message)
		assert.Equal(t, 1, replaysOf(own))
		assert.Zero(t, replaysOf(foreign))
	})

	t.Run("REST-495 the public id of something else is refused before anything runs", func(t *testing.T) {
		run := newRun(job, domain.RunStateFailed)
		jobID, err := domain.EncodeID(domain.IDPrefixJob, uuid.MustParse(job.ID))
		require.NoError(t, err)

		for _, path := range []string{"/v2/runs/bulk-cancel", "/v2/runs/bulk-replay"} {
			post(path, http.StatusNotFound, []string{public(domain.IDPrefixRun, run), jobID}, nil)
		}
		assert.Zero(t, replaysOf(run))
	})
}
