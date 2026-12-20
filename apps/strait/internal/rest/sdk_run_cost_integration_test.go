//go:build integration

package rest

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/publicid/publicidtest"
	"strait/internal/store"
	"strait/internal/testutil"
)

// runCost is what one run has been charged.
type runCost struct {
	LedgerRows int
	Ledger     int64
	Meter      int64
	Owed       int
}

func readRunCost(t *testing.T, api appRoleAPI, projectID, runID string) runCost {
	t.Helper()
	var c runCost
	require.NoError(t, api.db.Pool.QueryRow(context.Background(), `
		SELECT
			(SELECT count(*) FROM billing_cost_events WHERE run_id = $2),
			(SELECT COALESCE(sum(compute_cost_microusd), 0)::bigint FROM billing_cost_events WHERE run_id = $2),
			(SELECT COALESCE(sum(amount), 0)::bigint FROM usage_daily WHERE project_id = $1 AND meter = 'compute_cost'),
			(SELECT count(*) FROM run_cost_owed WHERE run_id = $2)`,
		projectID, runID).Scan(&c.LedgerRows, &c.Ledger, &c.Meter, &c.Owed))
	return c
}

// TestRUNS146_RunsEndedByTheSDKAreCharged pins that a run its own code ends costs what
// the executor would charge, once, however often the call is repeated.
func TestRUNS146_RunsEndedByTheSDKAreCharged(t *testing.T) {
	api := newAppRoleAPI(t)
	ctx := context.Background()

	endpoints := []struct {
		name  string
		path  string
		body  string
		state domain.RunStateName
	}{
		{name: "complete", path: "/complete", body: `{"result":{"ok":true}}`, state: domain.RunStateCompleted},
		{name: "fail", path: "/fail", body: `{"error":"boom"}`, state: domain.RunStateFailed},
	}
	for _, endpoint := range endpoints {
		start := func(t *testing.T) (string, *domain.JobRun, func() *httptest.ResponseRecorder) {
			t.Helper()
			projectID := newAppProject(t, api, "sdk-cost-"+endpoint.name+"-"+testutil.ID(t.Name()))
			job := testutil.MustCreateJob(t, ctx, api.admin, &testutil.JobOpts{ProjectID: &projectID})
			status := domain.RunStateRunning
			run := testutil.MustCreateRun(t, ctx, api.admin, job, &testutil.RunOpts{Status: &status})
			testutil.MustRecordCall(t, ctx, api.admin, run)
			return projectID, run, func() *httptest.ResponseRecorder {
				w := httptest.NewRecorder()
				publicidtest.Customer(api.srv).ServeHTTP(w, sdkRequest(t, http.MethodPost, "/v2/sdk/runs/"+run.ID+endpoint.path, run.ID, endpoint.body))
				return w
			}
		}

		t.Run("RUNS-146 "+endpoint.name+" charges the run once", func(t *testing.T) {
			projectID, run, call := start(t)

			w := call()
			require.Equal(t, http.StatusOK, w.Code, w.Body.String())
			stored, err := api.admin.GetRun(ctx, run.ID)
			require.NoError(t, err)
			require.Equal(t, endpoint.state, stored.Status)

			charged := runCost{LedgerRows: 1, Ledger: domain.HTTPRunCostMicroUSD, Meter: domain.HTTPRunCostMicroUSD}
			assert.Equal(t, charged, readRunCost(t, api, projectID, run.ID))

			repeat := call()
			assert.Less(t, repeat.Code, http.StatusInternalServerError, repeat.Body.String())
			assert.Equal(t, charged, readRunCost(t, api, projectID, run.ID), "a repeated call charges nothing")
		})

		t.Run("RUNS-146 "+endpoint.name+" under a budget leaves the cost to the recorder once", func(t *testing.T) {
			projectID, run, call := start(t)
			scope, err := store.NewProjectScope(projectID)
			require.NoError(t, err)
			_, err = api.admin.UpsertCostBudget(ctx, scope, domain.CostBudget{
				Scope: domain.CostBudgetProject, Period: domain.CostPeriodMonth,
				LimitMicroUSD: 1_000_000, OnBreach: domain.CostBudgetWarn,
			})
			require.NoError(t, err)

			w := call()
			require.Equal(t, http.StatusOK, w.Code, w.Body.String())
			call()

			assert.Equal(t, runCost{Owed: 1}, readRunCost(t, api, projectID, run.ID))
		})
	}
}

// TestRUNS146_RunsCanceledThroughTheAPIAreCharged pins that canceling a run whose call is out
// costs what ending it any other way would, once, under the role the server connects with.
func TestRUNS146_RunsCanceledThroughTheAPIAreCharged(t *testing.T) {
	api := newAppRoleAPI(t)
	ctx := context.Background()

	cancels := []struct {
		name string
		call func(projectID, runID string) *httptest.ResponseRecorder
	}{
		{name: "cancel", call: func(projectID, runID string) *httptest.ResponseRecorder {
			return api.internal(http.MethodPost, "/v2/runs/"+runID+"/cancel", projectID, "")
		}},
		{name: "bulk cancel", call: func(projectID, runID string) *httptest.ResponseRecorder {
			return api.internal(http.MethodPost, "/v2/runs/bulk-cancel", projectID, `{"run_ids":["`+runID+`"]}`)
		}},
	}
	for _, cancel := range cancels {
		t.Run("RUNS-146 "+cancel.name+" of a running run charges it once", func(t *testing.T) {
			projectID := newAppProject(t, api, "cancel-cost-"+testutil.ID(t.Name()))
			job := testutil.MustCreateJob(t, ctx, api.admin, &testutil.JobOpts{ProjectID: &projectID})
			queued := domain.RunStateQueued
			run := testutil.MustCreateRun(t, ctx, api.admin, job, &testutil.RunOpts{Status: &queued})
			require.NoError(t, api.admin.UpdateRunStatus(ctx, run.ID, domain.RunStateQueued, domain.RunStateRunning,
				map[string]any{"started_at": time.Now()}))
			testutil.MustRecordCall(t, ctx, api.admin, run)

			w := cancel.call(projectID, run.ID)
			require.Equal(t, http.StatusOK, w.Code, w.Body.String())
			repeat := cancel.call(projectID, run.ID)
			assert.Less(t, repeat.Code, http.StatusInternalServerError, repeat.Body.String())

			stored, err := api.admin.GetRun(ctx, run.ID)
			require.NoError(t, err)
			require.Equal(t, domain.RunStateCanceled, stored.Status)
			assert.Equal(t, runCost{LedgerRows: 1, Ledger: domain.HTTPRunCostMicroUSD, Meter: domain.HTTPRunCostMicroUSD},
				readRunCost(t, api, projectID, run.ID))
		})
	}
}
