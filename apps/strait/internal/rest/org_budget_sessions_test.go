//nolint:nilnil // test doubles answer "nothing there" with nil, nil
package rest

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/config"
	"strait/internal/domain"
	"strait/internal/store"
)

// TestSessionOrganizationBudgets pins who a signed-in person must be to read or
// change an organization's budgets: an owner or admin of it, whatever their
// project role.
func TestSessionOrganizationBudgets(t *testing.T) {
	t.Parallel()
	issuer := newSessIssuer(t)

	const base = "/v2/organizations/org-1/"
	routes := []struct{ name, method, path, body string }{
		{"list", http.MethodGet, base + "cost-budgets", ""},
		{"set", http.MethodPost, base + "cost-budgets", `{"period":"day","limit_microusd":5,"on_breach":"block"}`},
		{"delete", http.MethodDelete, base + "cost-budgets/budget-1", ""},
		{"set the timezone of", http.MethodPatch, base + "cost-budget-timezone", `{"timezone":"Asia/Tokyo"}`},
	}

	// serve sends request as a person who holds role in the organization owns,
	// holds projectRole in the session's project (which belongs to org-1), and
	// is an owner or nothing elsewhere.
	serve := func(t *testing.T, owns string, role domain.OrgRole, projectRole bool, request *http.Request) (
		*httptest.ResponseRecorder, *mockBudgetService, *APIStoreMock,
	) {
		t.Helper()
		ms := sessStore()
		if !projectRole {
			ms.GetMemberRoleFunc = func(context.Context, string, string) (*domain.ProjectMemberRole, error) { return nil, nil }
			ms.GetUserPermissionsFunc = func(context.Context, string, string) ([]string, error) { return nil, nil }
		}
		ms.ResolveOrgScopeFunc = func(_ context.Context, orgID string) (store.OrgScope, error) {
			if orgID == "org-1" {
				return store.NewOrgScope(orgID, sessTestProject)
			}
			return store.NewOrgScope(orgID, "44444444-4444-4444-4444-444444444444")
		}
		ms.GetOrgRoleFunc = func(_ context.Context, org store.OrgScope, _ string) (domain.OrgRole, error) {
			if org.OrgID() != owns {
				return "", nil
			}
			return role, nil
		}
		srv := NewServer(ServerDeps{
			Config: &config.Config{
				InternalSecret: "test-secret-value", JWTSigningKey: testJWTSigningKey,
				SessionJWKSURL: issuer.server.URL, SessionIssuer: "https://dashboard.test", SessionAudience: "strait-session",
			},
			Store: ms,
			Queue: &mockQueue{},
		})
		closeOnCleanup(t, srv)
		budgets := &mockBudgetService{}
		srv.budgetService = budgets
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, request)
		return w, budgets, ms
	}
	untouched := func(t *testing.T, budgets *mockBudgetService) {
		t.Helper()
		assert.Empty(t, budgets.orgSet)
		assert.Empty(t, budgets.deleted)
		assert.Empty(t, budgets.timezones)
	}

	for _, route := range routes {
		for _, role := range []domain.OrgRole{domain.OrgRoleOwner, domain.OrgRoleAdmin} {
			t.Run("USE-130 an "+string(role)+" with no project role may "+route.name+" budgets", func(t *testing.T) {
				t.Parallel()
				w, _, _ := serve(t, "org-1", role, false, sessRequest(issuer.token(t, time.Now()), route.method, route.path, route.body))

				assert.Less(t, w.Code, http.StatusMultipleChoices, w.Body.String())
			})
		}
		t.Run("USE-130 a project admin who is a plain member may not "+route.name+" budgets", func(t *testing.T) {
			t.Parallel()
			w, budgets, _ := serve(t, "org-1", domain.OrgRoleMember, true, sessRequest(issuer.token(t, time.Now()), route.method, route.path, route.body))

			assert.Equal(t, http.StatusForbidden, w.Code, w.Body.String())
			untouched(t, budgets)
		})
		t.Run("USE-130 an owner of another organization reads none to "+route.name, func(t *testing.T) {
			t.Parallel()
			// A member of nothing here, then an owner whose session is in org-1
			// asking about the organization they do own.
			for _, owns := range []string{"org-1", "org-2"} {
				path := "/v2/organizations/org-2/" + route.path[len(base):]
				if owns == "org-2" {
					path = route.path
				}
				w, budgets, _ := serve(t, owns, domain.OrgRoleOwner, true, sessRequest(issuer.token(t, time.Now()), route.method, path, route.body))

				assert.Equal(t, http.StatusNotFound, w.Code, "%s: %s", path, w.Body.String())
				untouched(t, budgets)
			}
		})
	}

	t.Run("USE-130 a change by a person is recorded in their project", func(t *testing.T) {
		t.Parallel()
		w, budgets, ms := serve(t, "org-1", domain.OrgRoleAdmin, false,
			sessRequest(issuer.token(t, time.Now()), http.MethodPost, base+"cost-budgets", `{"period":"day","limit_microusd":5,"on_breach":"block"}`))

		require.Equal(t, http.StatusCreated, w.Code, w.Body.String())
		require.Len(t, budgets.orgSet, 1)
		require.NotEmpty(t, ms.AppendAuditEventsCalls())
		event := ms.AppendAuditEventsCalls()[0].Events[0]
		assert.Equal(t, sessTestProject, event.ProjectID)
		assert.Equal(t, sessTestUser, event.ActorID)
	})

	t.Run("USE-128 a time zone change is audited with the organization and the new zone", func(t *testing.T) {
		t.Parallel()
		w, budgets, ms := serve(t, "org-1", domain.OrgRoleOwner, false,
			sessRequest(issuer.token(t, time.Now()), http.MethodPatch, base+"cost-budget-timezone", `{"timezone":"Asia/Tokyo"}`))

		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		require.Equal(t, []string{"Asia/Tokyo"}, budgets.timezones)
		require.NotEmpty(t, ms.AppendAuditEventsCalls())
		event := ms.AppendAuditEventsCalls()[0].Events[0]
		assert.Equal(t, domain.AuditActionCostBudgetTimezoneUpdated, event.Action)
		assert.Equal(t, sessTestProject, event.ProjectID)
		assert.Equal(t, sessTestUser, event.ActorID)
		assert.Equal(t, "organization", event.ResourceType)
		assert.Equal(t, "org-1", event.ResourceID)
		assert.Contains(t, string(event.Details), `"timezone":"Asia/Tokyo"`)
	})

	t.Run("SEC-004 the management secret acting in another organization's project reads none", func(t *testing.T) {
		t.Parallel()
		request := authedRequest(http.MethodPost, "/v2/organizations/org-2/cost-budgets", `{"period":"day","limit_microusd":5,"on_breach":"block"}`)
		request.Header.Set("X-Project-Id", sessTestProject)

		w, budgets, _ := serve(t, "org-1", domain.OrgRoleOwner, true, request)

		assert.Equal(t, http.StatusNotFound, w.Code, w.Body.String())
		untouched(t, budgets)
	})
}
