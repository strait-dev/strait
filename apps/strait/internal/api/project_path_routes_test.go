package api

import (
	"context"
	"net/http"
	"testing"

	"strait/internal/domain"
	"strait/internal/store"

	"github.com/stretchr/testify/assert"
)

// projectPathServer authenticates every request as key, in an organization of
// two projects.
func projectPathServer(t *testing.T, key domain.APIKey) (*Server, *mockBudgetService, *mockAnomalyService) {
	t.Helper()
	key.ID = "key-1"
	ms := withProjectOrgs(&APIStoreMock{
		GetAPIKeyByHashFunc: func(context.Context, string) (*domain.APIKey, error) {
			copied := key
			return &copied, nil
		},
		GetProjectSettingsFunc: func(context.Context, store.ProjectScope) (domain.ProjectSettings, error) {
			return domain.ProjectSettings{}, nil
		},
	}, map[string]string{"proj-a": "org-1", "proj-b": "org-1"})
	budgets, anomalies := &mockBudgetService{}, &mockAnomalyService{}
	return newUsageTestServerFull(t, usageTestServerOpts{store: ms, budgetSvc: budgets, anomalySvc: anomalies}), budgets, anomalies
}

// A budget and an anomaly threshold belong to the whole project or the whole
// organization, so a key bound to one environment changes neither.
func TestEnvironmentKeyCannotChangeBudgetsOrThresholds(t *testing.T) {
	t.Parallel()

	manage := []string{domain.ScopeProjectsRead, domain.ScopeProjectsManage}
	budgetWrites := []struct{ method, url, body string }{
		{http.MethodPut, "/v1/project-budget", `{"project_id":"proj-a","budget_microusd":1,"action":"block"}`},
		{http.MethodPut, "/v1/project-budget", `{"project_id":"proj-a","budget_microusd":-1,"action":"block"}`},
		{http.MethodPut, "/v1/cost-budgets", `{"project_id":"proj-a","period":"day","limit_microusd":1,"on_breach":"block"}`},
		{http.MethodDelete, "/v1/cost-budgets/budget-1?project_id=proj-a", ""},
	}
	thresholds := `{"warning_threshold":3,"critical_threshold":10}`

	for name, key := range map[string]domain.APIKey{
		"a project's environment key": {ProjectID: "proj-a", EnvironmentID: "env-1", Scopes: manage},
		"an organization key bound to an environment": {
			ProjectID: "proj-a", OrgID: "org-1", EnvironmentID: "env-1", Scopes: manage,
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			srv, budgets, anomalies := projectPathServer(t, key)

			for _, write := range budgetWrites {
				got := serveWithAPIKey(srv, write.method, write.url, write.body)
				assert.Equal(t, http.StatusForbidden, got.Code, "%s %s: %s", write.method, write.url, got.Body.String())
			}
			got := serveWithAPIKey(srv, http.MethodPut, "/v1/anomaly-config?org_id=org-1", thresholds)
			assert.Equal(t, http.StatusForbidden, got.Code, got.Body.String())

			assert.Empty(t, budgets.projectSet)
			assert.Empty(t, budgets.deleted)
			assert.Zero(t, anomalies.setCalls)
		})
	}

	t.Run("an organization key bound to no environment sets thresholds", func(t *testing.T) {
		t.Parallel()
		srv, _, anomalies := projectPathServer(t, domain.APIKey{ProjectID: "proj-a", OrgID: "org-1", Scopes: manage})

		got := serveWithAPIKey(srv, http.MethodPut, "/v1/anomaly-config?org_id=org-1", thresholds)

		assert.Equal(t, http.StatusOK, got.Code, got.Body.String())
		assert.Equal(t, 1, anomalies.setCalls)
	})

	t.Run("an organization key bound to an environment reaches no other project", func(t *testing.T) {
		t.Parallel()
		srv, _, _ := projectPathServer(t, domain.APIKey{
			ProjectID: "proj-a", OrgID: "org-1", EnvironmentID: "env-1",
			Scopes: []string{domain.ScopeJobsRead},
		})

		got := serveWithAPIKey(srv, http.MethodGet, "/v1/projects/proj-b/settings", "")

		assert.Equal(t, http.StatusForbidden, got.Code, got.Body.String())
	})
}
