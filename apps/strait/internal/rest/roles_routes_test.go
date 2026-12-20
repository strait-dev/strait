package rest

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/samber/lo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/config"
	"strait/internal/domain"
	"strait/internal/store"
)

// roleRoutesGolden says for every operation which built-in role lets a person in. STRAIT_UPDATE_GOLDEN=1 writes it
// again: read the difference, because it is a change of who may do what.
const roleRoutesGolden = "testdata/role_routes.txt"

const walkedID = "0197f3c2-7d5e-7c3a-9b1f-3f2a1c0d9e8b"

// walkedCaller is a person with a role in the project, in its organization, or in both.
type walkedCaller struct {
	name    string
	orgRole domain.OrgRole
}

// walkedCallers are members of the organization with each built-in role of the project and with none, and then the two
// who manage the organization and have no role in the project.
var walkedCallers = []walkedCaller{
	{"admin", domain.OrgRoleMember},
	{"operator", domain.OrgRoleMember},
	{"viewer", domain.OrgRoleMember},
	{"triggerer", domain.OrgRoleMember},
	{"member", domain.OrgRoleMember},
	{"org-admin", domain.OrgRoleAdmin},
	{"org-owner", domain.OrgRoleOwner},
}

// walkRequest is a call of the operation that says nothing but where it goes, so what refuses it with 403 is a check
// of the caller.
func walkRequest(op *operation) (method, path, body string) {
	body = "{}"
	if op.method == http.MethodGet || op.method == http.MethodDelete {
		body = ""
	}
	// This one reads the role before it looks at the caller.
	if op.id == "self-grant-role" {
		body = `{"role_id":"` + walkedID + `"}`
	}
	// This one names the organization in its body.
	if op.id == "create-project" {
		body = `{"organization_id":"` + walkedID + `","name":"walked"}`
	}
	return op.method, pathParamPattern.ReplaceAllString(op.path, walkedID), body
}

// walkedBudgets is a budget service that nothing gets to: the walk looks at who is let in.
type walkedBudgets struct{ BudgetService }

// Who may call what is this one saved file. It changes only together with the routes or the roles.
func TestREST569_EveryOperationWithEveryBuiltInRole(t *testing.T) {
	t.Parallel()
	ops := lo.Filter(mountedTable(t).ops, func(op *operation, _ int) bool {
		return lo.Contains([]string{"customer", "stream", "download"}, publicPlane(op.plane))
	})
	answers := map[string][]string{}
	issuer := newSessIssuer(t)
	for _, caller := range walkedCallers {
		permissions := domain.BuiltInRolePermissions[caller.name]
		srv := newUsageTestServerFull(t, usageTestServerOpts{
			config: &config.Config{
				InternalSecret: "test-secret-value", JWTSigningKey: testJWTSigningKey,
				SessionJWKSURL: issuer.server.URL, SessionIssuer: "https://dashboard.test", SessionAudience: "strait-session",
			},
			store: withProjectOrgs(&APIStoreMock{
				GetUserPermissionsFunc: func(context.Context, string, string) ([]string, error) { return slices.Clone(permissions), nil },
				GetMemberRoleFunc: func(context.Context, string, string) (*domain.ProjectMemberRole, error) {
					if len(permissions) == 0 {
						return nil, nil //nolint:nilnil // The person has no role in the project.
					}
					return &domain.ProjectMemberRole{ProjectID: walkedID, UserID: sessTestUser, RoleID: walkedID}, nil
				},
				GetResourcePoliciesFunc: func(context.Context, string, string, string, string) ([]string, error) { return nil, nil },
				GetOrgRoleFunc:          func(context.Context, store.OrgScope, string) (domain.OrgRole, error) { return caller.orgRole, nil },
				GetOrgMembershipFunc: func(context.Context, store.ProjectScope, string) (domain.OrgMembership, error) {
					return domain.OrgMembership{OrgID: walkedID, Role: caller.orgRole}, nil
				},
			}, map[string]string{walkedID: walkedID}),
			costSvc:   &mockCostService{},
			budgetSvc: walkedBudgets{},
		})
		token := issuer.token(t, time.Now())
		for _, op := range ops {
			method, path, body := walkRequest(op)
			ctx, cancel := context.WithCancel(t.Context())
			// A stream answers until its caller leaves.
			if op.plane == PlaneStream {
				cancel()
			}
			w := httptest.NewRecorder()
			srv.ServeHTTP(w, oidcRequest(method, path, body, token, walkedID).WithContext(ctx))
			cancel()
			require.NotEqual(t, http.StatusUnauthorized, w.Code, "%s: %s", op.name(), w.Body)
			allowed := "-"
			if w.Code != http.StatusForbidden {
				allowed = caller.name
			}
			answers[op.id] = append(answers[op.id], allowed)
		}
	}
	lines := lo.MapToSlice(answers, func(id string, roles []string) string {
		return fmt.Sprintf("%s %s\n", id, strings.Join(roles, " "))
	})
	slices.Sort(lines)
	got := strings.Join(lines, "")
	if os.Getenv("STRAIT_UPDATE_GOLDEN") != "" {
		require.NoError(t, os.WriteFile(roleRoutesGolden, []byte(got), 0o600))
	}
	want, err := os.ReadFile(roleRoutesGolden)
	require.NoError(t, err)
	assert.Empty(t, cmp.Diff(strings.Split(string(want), "\n"), strings.Split(got, "\n")))
}

// approvedPermission is the permission of an operation in the words of the route table.
func approvedPermission(op *operation) string {
	switch {
	case op.plane == PlaneRun || op.plane == PlaneWorkflowCall:
		return "run_token"
	case publicPlane(op.plane) == "public":
		return "public"
	case op.permission.secret:
		return "internal_secret"
	case op.permission.any:
		return strings.Join(op.permission.scopes, " | ")
	default:
		return strings.Join(op.permission.scopes, " & ")
	}
}

// Every operation asks for what the approved route table says. "named" is a rule that the handler adds, and the file
// says which permissions are part of it.
func TestREST569_ThePermissionsAreTheApprovedOnes(t *testing.T) {
	t.Parallel()
	approved := approvedRoutes(t)
	for _, op := range mountedTable(t).ops {
		want, ok := approved[op.id]
		if !ok {
			continue
		}
		permission := strings.TrimPrefix(strings.TrimPrefix(want.permission, "named"), ": ")
		// The trigger of the target is checked by the handler, which knows the target.
		permission, _, _ = strings.Cut(permission, " & (")
		assert.Equal(t, permission, approvedPermission(op), op.name())
	}
}
