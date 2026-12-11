//nolint:nilnil // test doubles answer "nothing there" with nil, nil
package api

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/config"
	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/usage"
)

// holdPerson is a signed-in person in the session's project, which belongs to
// org-1.
type holdPerson struct {
	// owns is the organization role is held in.
	owns        string
	role        domain.OrgRole
	projectRole bool
	roleErr     error
}

func (p holdPerson) serve(t *testing.T, issuer sessIssuer, method, path string) (
	*httptest.ResponseRecorder, *mockBudgetService, *APIStoreMock,
) {
	t.Helper()
	ms := sessStore()
	if !p.projectRole {
		ms.GetMemberRoleFunc = func(context.Context, string, string) (*domain.ProjectMemberRole, error) { return nil, nil }
		ms.GetUserPermissionsFunc = func(context.Context, string, string) ([]string, error) { return nil, nil }
	}
	ms.GetProjectFunc = func(_ context.Context, scope store.ProjectScope) (*domain.Project, error) {
		return &domain.Project{ID: scope.ProjectID(), OrgID: "org-1"}, nil
	}
	ms.ResolveOrgScopeFunc = func(_ context.Context, orgID string) (store.OrgScope, error) {
		return store.NewOrgScope(orgID, sessTestProject)
	}
	ms.GetOrgRoleFunc = func(_ context.Context, org store.OrgScope, _ string) (domain.OrgRole, error) {
		if p.roleErr != nil || org.OrgID() != p.owns {
			return "", p.roleErr
		}
		return p.role, nil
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
	srv.ServeHTTP(w, sessRequest(issuer.token(t, time.Now()), method, path, ""))
	srv.Close()
	return w, budgets, ms
}

func TestSessionHoldApproval(t *testing.T) {
	t.Parallel()
	issuer := newSessIssuer(t)
	approve := "/v1/cost-holds/run-1/approve?project_id=" + sessTestProject

	for _, role := range []domain.OrgRole{domain.OrgRoleOwner, domain.OrgRoleAdmin} {
		t.Run("USE-130 an "+string(role)+" with no project role approves for the organization, audited", func(t *testing.T) {
			t.Parallel()
			w, budgets, ms := holdPerson{owns: "org-1", role: role}.serve(t, issuer, http.MethodPost, approve)

			require.Equal(t, http.StatusOK, w.Code, w.Body.String())
			assert.Equal(t, []usage.BudgetApprover{{ID: sessTestUser, Organization: true}}, budgets.approvals)
			require.NotEmpty(t, ms.AppendAuditEventsCalls())
			event := ms.AppendAuditEventsCalls()[0].Events[0]
			assert.Equal(t, domain.AuditActionCostHoldApproved, event.Action)
			assert.Equal(t, sessTestProject, event.ProjectID)
			assert.Equal(t, sessTestUser, event.ActorID)
			assert.Equal(t, "user", event.ActorType)
			assert.Equal(t, "run-1", event.ResourceID)
		})
	}

	t.Run("USE-130 an owner who also manages the project approves for both", func(t *testing.T) {
		t.Parallel()
		w, budgets, _ := holdPerson{owns: "org-1", role: domain.OrgRoleOwner, projectRole: true}.serve(t, issuer, http.MethodPost, approve)

		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		assert.Equal(t, []usage.BudgetApprover{{ID: sessTestUser, Project: true, Organization: true}}, budgets.approvals)
	})

	t.Run("USE-130 a project manager who is a plain member approves for the project only", func(t *testing.T) {
		t.Parallel()
		w, budgets, _ := holdPerson{owns: "org-1", role: domain.OrgRoleMember, projectRole: true}.serve(t, issuer, http.MethodPost, approve)

		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		assert.Equal(t, []usage.BudgetApprover{{ID: sessTestUser, Project: true}}, budgets.approvals)
	})

	for name, tc := range map[string]struct {
		person holdPerson
		path   string
	}{
		"a plain member with no project role":  {holdPerson{owns: "org-1", role: domain.OrgRoleMember}, approve},
		"an owner of another organization":     {holdPerson{owns: "org-2", role: domain.OrgRoleOwner}, approve},
		"an owner naming a project not theirs": {holdPerson{owns: "org-1", role: domain.OrgRoleOwner}, "/v1/cost-holds/run-1/approve?project_id=44444444-4444-4444-4444-444444444444"},
	} {
		t.Run("USE-130 "+name+" approves nothing", func(t *testing.T) {
			t.Parallel()
			w, budgets, _ := tc.person.serve(t, issuer, http.MethodPost, tc.path)

			assert.Equal(t, http.StatusForbidden, w.Code, w.Body.String())
			assert.Empty(t, budgets.approvals)
		})
	}

	t.Run("USE-130 an organization role that cannot be read approves nothing", func(t *testing.T) {
		t.Parallel()
		person := holdPerson{owns: "org-1", role: domain.OrgRoleOwner, roleErr: errors.New("database unavailable")}

		w, budgets, _ := person.serve(t, issuer, http.MethodPost, approve)

		assert.GreaterOrEqual(t, w.Code, http.StatusInternalServerError, w.Body.String())
		assert.Empty(t, budgets.approvals)
	})

	t.Run("USE-130 an organization role opens no other budget route of a project", func(t *testing.T) {
		t.Parallel()
		person := holdPerson{owns: "org-1", role: domain.OrgRoleOwner}
		for _, path := range []string{"/v1/cost-holds?project_id=", "/v1/cost-budgets?project_id="} {
			w, _, _ := person.serve(t, issuer, http.MethodGet, path+sessTestProject)

			assert.Equal(t, http.StatusForbidden, w.Code, "%s: %s", path, w.Body.String())
		}
	})
}
