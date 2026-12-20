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
	"strait/internal/usage"
)

// USE-211: a person pauses a job run that a budget already holds. From then on only a resume ends the pause.
func TestUSE211_APauseOfAHeldJobRunIsKept(t *testing.T) {
	api := newAppRoleAPI(t)
	projectID := newAppProject(t, api, "pause-held-run")
	scope, err := store.NewProjectScope(projectID)
	require.NoError(t, err)
	q := store.New(api.db.Pool)
	budgets := usage.NewBudgets(usage.NewPGBudgetStore(q), nil)
	limit := func(t *testing.T, microUSD int64) {
		t.Helper()
		_, err := q.UpsertCostBudget(t.Context(), scope, domain.CostBudget{
			Scope: domain.CostBudgetProject, Period: domain.CostPeriodDay, LimitMicroUSD: microUSD, OnBreach: domain.CostBudgetHold,
		})
		require.NoError(t, err)
	}
	rec := api.internal(http.MethodPost, "/v2/jobs", projectID,
		`{"project_id":"`+projectID+`","name":"held","slug":"held","endpoint_url":"https://example.com/run"}`)
	require.Equal(t, http.StatusCreated, rec.Code, rec.Body.String())
	var job domain.Job
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &job))

	// held triggers a run that its first claim finds without a budget.
	held := func(t *testing.T) string {
		t.Helper()
		limit(t, 0)
		rec := api.internal(http.MethodPost, "/v2/jobs/"+job.ID+"/trigger", projectID, `{"payload":{}}`)
		require.Equal(t, http.StatusCreated, rec.Code, rec.Body.String())
		var run domain.JobRun
		require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &run))
		require.NoError(t, q.UpdateRunStatus(t.Context(), run.ID, domain.RunStateQueued, domain.RunStateRunning, nil))
		claim := usage.RunClaim{ProjectID: projectID, JobID: job.ID, RunID: run.ID, State: domain.RunStateRunning}
		require.NoError(t, api.db.Pool.QueryRow(t.Context(), `SELECT ready_generation FROM runs WHERE id = $1`, run.ID).Scan(&claim.Generation))
		require.ErrorIs(t, budgets.Admit(t.Context(), claim), usage.ErrBudgetHeld)
		return run.ID
	}
	act := func(t *testing.T, runID, action string) {
		t.Helper()
		rec := api.internal(http.MethodPost, "/v2/runs/"+runID+"/"+action, projectID, `{}`)
		require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	}
	state := func(t *testing.T, runID string) (state string, audited int) {
		t.Helper()
		require.NoError(t, api.db.Pool.QueryRow(t.Context(), `
			SELECT state, (SELECT count(*)::int FROM record_entries WHERE subject_id = $1::text AND action = 'run.paused')
			FROM runs WHERE id = $1::text::uuid`, runID).Scan(&state, &audited))
		return state, audited
	}

	t.Run("USE-211 a budget with room does not end the pause of a person", func(t *testing.T) {
		paused, other := held(t), held(t)
		act(t, paused, "pause")
		act(t, paused, "pause")

		limit(t, 1_000_000)
		_, err := budgets.ReleaseHeld(t.Context())
		require.NoError(t, err)

		got, audited := state(t, paused)
		assert.Equal(t, "paused", got)
		assert.Equal(t, 1, audited, "the pause that changed something is audited, the second one is not")
		got, _ = state(t, other)
		assert.Equal(t, "queued", got, "a hold that nobody paused ends with the room")

		act(t, paused, "resume")
		got, _ = state(t, paused)
		assert.Equal(t, "queued", got)
	})
}
