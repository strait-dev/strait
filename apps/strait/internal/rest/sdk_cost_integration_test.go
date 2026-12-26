//go:build integration

package rest

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/config"
	"strait/internal/domain"
	"strait/internal/publicid/publicidtest"
	"strait/internal/store"
	"strait/internal/testutil"
	"strait/internal/usage"
)

// TestIntegration_SDKCost reports cost through the route with a run token, against the
// real store: the run is found through the token's project, the cost lands in the ledger,
// and a passed per-run budget ends the run.
func TestIntegration_SDKCost(t *testing.T) {
	ctx := context.Background()
	db := getTriggerLimitTestDB(t)
	require.NoError(t, db.CleanTables(ctx))

	q := store.NewWithContextRouting(appRoleScopedPool(t, db))
	srv := NewServer(ServerDeps{
		Config:        &config.Config{InternalSecret: "test-secret-value", MaxBulkTriggerItems: 500, JWTSigningKey: testJWTSigningKey},
		Store:         q,
		Queue:         newTriggerLimitPgQueQueue(t, db),
		BudgetService: usage.NewBudgets(usage.NewPGBudgetStore(q), nil),
	})
	closeOnCleanup(t, srv)

	projectID := testutil.ID("project-" + uuid.Must(uuid.NewV7()).String())
	_, err := db.Pool.Exec(ctx, `INSERT INTO projects (id, name) VALUES ($1, $2)`, projectID, "cost report project")
	require.NoError(t, err)
	job := testutil.MustCreateJob(t, ctx, q, &testutil.JobOpts{ProjectID: &projectID})
	status := domain.RunStateRunning
	run := testutil.MustCreateRun(t, ctx, q, job, &testutil.RunOpts{Status: &status})
	scope, err := store.NewProjectScope(projectID)
	require.NoError(t, err)
	_, err = q.UpsertCostBudget(ctx, scope, domain.CostBudget{
		Scope: domain.CostBudgetJob, ScopeID: job.ID, Period: domain.CostPeriodRun,
		LimitMicroUSD: 100, OnBreach: domain.CostBudgetBlock,
	})
	require.NoError(t, err)

	report := func(body string) *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		publicidtest.Customer(srv).ServeHTTP(w, sdkRequest(t, http.MethodPost, "/v2/sdk/runs/"+run.ID+"/cost", run.ID, body))
		return w
	}
	decode := func(w *httptest.ResponseRecorder) SDKCostResponse {
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		var body SDKCostResponse
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), &body))
		return body
	}

	first := decode(report(`{"cost_microusd":60}`))
	assert.Equal(t, SDKCostResponse{RunCostMicroUSD: 60, Status: domain.RunStateRunning}, first, "USE-061 under the limit")

	second := decode(report(`{"cost_microusd":101}`))
	assert.Equal(t, int64(101), second.RunCostMicroUSD, "USE-061 the second report records the difference")
	assert.True(t, second.Stop)
	assert.Equal(t, domain.RunStateDeadLetter, second.Status)

	var state, reason string
	require.NoError(t, db.Pool.QueryRow(ctx, `SELECT state, failure_reason FROM runs WHERE id = $1`, run.ID).Scan(&state, &reason))
	assert.Equal(t, "dead_letter", state)
	assert.Equal(t, "non_retryable", reason)

	var recorded int64
	require.NoError(t, db.Pool.QueryRow(ctx,
		`SELECT SUM(compute_cost_microusd)::bigint FROM billing_cost_events WHERE run_id = $1`, run.ID).Scan(&recorded))
	assert.Equal(t, int64(101), recorded)

	assert.Equal(t, http.StatusGone, report(`{"cost_microusd":200}`).Code, "USE-061 an ended run reports no more")
}
