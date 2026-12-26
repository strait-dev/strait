//go:build integration

package rest

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/config"
	"strait/internal/domain"
	"strait/internal/testutil"
)

// roleProject is a project with two admins, "boss" and "target", a person who only manages roles,
// and a person who only reads.
type roleProject struct {
	appRoleAPI
	id                     string
	owners, leads, readers string
	managerKey, adminKey   string
}

func newRoleProject(t *testing.T, api appRoleAPI, name, targetRole string) roleProject {
	t.Helper()
	ctx := context.Background()
	p := roleProject{appRoleAPI: api, id: newAppProject(t, api, name)}
	role := func(name, parent string, permissions ...string) string {
		r := &domain.ProjectRole{ProjectID: p.id, Name: name, Permissions: permissions, ParentRoleID: parent}
		require.NoError(t, api.admin.CreateProjectRole(ctx, r))
		return r.ID
	}
	p.owners = role("owners", "", domain.PermissionAll)
	p.leads = role("leads", p.owners, domain.PermissionJobsRead)
	p.readers = role("readers", "", domain.PermissionJobsRead)
	managers := role("managers", "", domain.PermissionJobsRead, domain.PermissionRBACManage)
	bosses := role("bosses", "", domain.PermissionAll)

	for user, roleID := range map[string]string{
		"boss": bosses, "manager": managers, "reader": p.readers,
		"target": map[string]string{"owners": p.owners, "leads": p.leads}[targetRole],
	} {
		rec := api.internal(http.MethodPut, "/v2/instance/organizations/org-"+name+"/members/"+user, "", memberBody("member"))
		require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
		require.NoError(t, api.admin.AssignMemberRole(ctx, &domain.ProjectMemberRole{ProjectID: p.id, UserID: user, RoleID: roleID}))
	}
	require.NoError(t, api.admin.CreateResourcePolicy(ctx, &domain.ResourcePolicy{
		ProjectID: p.id, ResourceType: "job", ResourceID: testutil.ID("job"), UserID: "target", Actions: []string{domain.PermissionJobsWrite},
	}))

	key := func(scopes string) string {
		rec := api.internal(http.MethodPost, "/v2/api-keys", p.id,
			`{"project_id":"`+p.id+`","name":"key","expires_in_days":1,"scopes":[`+scopes+`]}`)
		require.Equal(t, http.StatusCreated, rec.Code, rec.Body.String())
		var created CreateAPIKeyResponse
		require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &created))
		return created.Key
	}
	p.managerKey, p.adminKey = key(`"jobs:read","rbac:manage"`), key(`"*"`)
	return p
}

// signIn lets the server take the session tokens of a dashboard, and returns what sends a request
// as a signed-in person.
func signIn(t *testing.T, api appRoleAPI) func(p roleProject, person, method, path, body string) *httptest.ResponseRecorder {
	t.Helper()
	issuer := newSessIssuer(t)
	api.srv.sessions = newSessionVerifier(&config.Config{
		SessionJWKSURL: issuer.server.URL, SessionIssuer: "https://dashboard.test", SessionAudience: "strait-session",
	})
	return func(p roleProject, person, method, path, body string) *httptest.ResponseRecorder {
		token := jwt.NewWithClaims(jwt.SigningMethodRS256, jwt.MapClaims{
			"iss": "https://dashboard.test", "aud": "strait-session", "sub": person, "sid": "session-" + person,
			"token_use": "session", "project_id": p.id,
			"iat": time.Now().Unix(), "exp": time.Now().Add(5 * time.Minute).Unix(),
		})
		token.Header["kid"] = "dash-1"
		signed, err := token.SignedString(issuer.key)
		require.NoError(t, err)
		return p.bearer(method, path, signed, body)
	}
}

// state is everything a role change writes: who holds which role, what each role gives, and the
// policies of the members.
func (p roleProject) state(t *testing.T) string {
	t.Helper()
	var state string
	require.NoError(t, p.db.Pool.QueryRow(context.Background(), `
		SELECT concat_ws(E'\n',
			(SELECT string_agg(user_id || ' holds ' || role_id, ', ' ORDER BY user_id) FROM project_member_roles WHERE project_id = $1),
			(SELECT string_agg(id || name || permissions::text || coalesce(parent_role_id::text, ''), ', ' ORDER BY id) FROM project_roles WHERE project_id = $1),
			(SELECT string_agg(user_id || actions::text, ', ' ORDER BY user_id) FROM resource_policies WHERE project_id = $1))`,
		p.id).Scan(&state))
	return state
}

// TestOnlyAnAdminRemovesAnAdmin_ACC261 sends every request that can end a member's admin right. Only
// a caller who is an admin may make it; a refused one changes nothing.
func TestOnlyAnAdminRemovesAnAdmin_ACC261(t *testing.T) {
	api := newAppRoleAPI(t)
	as := signIn(t, api)

	ways := []struct {
		name, targetRole string
		method           string
		request          func(roleProject) (path, body string)
		bulk             bool
	}{
		{name: "remove the member", targetRole: "owners", method: http.MethodDelete, request: func(roleProject) (string, string) {
			return "/v2/members/target", ""
		}},
		{name: "remove a member who is an admin through a parent role", targetRole: "leads", method: http.MethodDelete, request: func(roleProject) (string, string) {
			return "/v2/members/target", ""
		}},
		{name: "give the member another role", targetRole: "owners", method: http.MethodPut, request: func(p roleProject) (string, string) {
			return "/v2/members/target", `{"role_id":"` + p.readers + `"}`
		}},
		{name: "give another role in bulk", targetRole: "owners", method: http.MethodPost, bulk: true, request: func(p roleProject) (string, string) {
			return "/v2/members/bulk-assign", `{"items":[{"user_id":"target","role_id":"` + p.readers + `"}]}`
		}},
		{name: "narrow the role", targetRole: "owners", method: http.MethodPatch, request: func(p roleProject) (string, string) {
			return "/v2/roles/" + p.owners, `{"name":"owners","permissions":["jobs:read"]}`
		}},
		{name: "narrow the parent role", targetRole: "leads", method: http.MethodPatch, request: func(p roleProject) (string, string) {
			return "/v2/roles/" + p.owners, `{"name":"owners","permissions":["jobs:read"]}`
		}},
		{name: "take the parent off the role", targetRole: "leads", method: http.MethodPatch, request: func(p roleProject) (string, string) {
			return "/v2/roles/" + p.leads, `{"name":"leads","permissions":["jobs:read"],"parent_role_id":null}`
		}},
		{name: "delete the role", targetRole: "owners", method: http.MethodDelete, request: func(p roleProject) (string, string) {
			return "/v2/roles/" + p.owners, ""
		}},
		{name: "delete the parent role", targetRole: "leads", method: http.MethodDelete, request: func(p roleProject) (string, string) {
			return "/v2/roles/" + p.owners, ""
		}},
	}
	callers := []struct {
		name  string
		admin bool
		send  func(p roleProject, method, path, body string) *httptest.ResponseRecorder
	}{
		{name: "a key with rbac:manage", send: func(p roleProject, method, path, body string) *httptest.ResponseRecorder {
			return p.bearer(method, path, p.managerKey, body)
		}},
		{name: "a person with rbac:manage", send: func(p roleProject, method, path, body string) *httptest.ResponseRecorder {
			return as(p, "manager", method, path, body)
		}},
		{name: "an admin key", admin: true, send: func(p roleProject, method, path, body string) *httptest.ResponseRecorder {
			return p.bearer(method, path, p.adminKey, body)
		}},
		{name: "an admin", admin: true, send: func(p roleProject, method, path, body string) *httptest.ResponseRecorder {
			return as(p, "boss", method, path, body)
		}},
		{name: "the management secret", admin: true, send: func(p roleProject, method, path, body string) *httptest.ResponseRecorder {
			return p.internal(method, path, p.id, body)
		}},
	}
	for i, way := range ways {
		for j, caller := range callers {
			t.Run("ACC-261 "+way.name+" as "+caller.name, func(t *testing.T) {
				p := newRoleProject(t, api, fmt.Sprintf("admin-removal-%d-%d", i, j), way.targetRole)
				before := p.state(t)
				path, body := way.request(p)

				rec := caller.send(p, way.method, path, body)

				if caller.admin {
					assert.Less(t, rec.Code, http.StatusBadRequest, rec.Body.String())
					assert.NotEqual(t, before, p.state(t))
					return
				}
				if way.bulk {
					assert.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
					assert.Contains(t, rec.Body.String(), `"code":"forbidden"`)
				} else {
					assert.Equal(t, http.StatusForbidden, rec.Code, rec.Body.String())
				}
				assert.Contains(t, rec.Body.String(), "only an admin can remove an admin")
				assert.Equal(t, before, p.state(t))
			})
		}
	}
}

// TestRoleManagerStillManagesOtherMembers_ACC262 keeps every change that ends no admin open to a
// caller with rbac:manage.
func TestRoleManagerStillManagesOtherMembers_ACC262(t *testing.T) {
	api := newAppRoleAPI(t)
	p := newRoleProject(t, api, "role-manager", "owners")

	for _, change := range []struct {
		name, method, path, body string
		want                     int
	}{
		{"edit a role no admin holds", http.MethodPatch, "/v2/roles/" + p.readers, `{"name":"readers","permissions":["jobs:read"],"description":"read"}`, http.StatusOK},
		{"reassign a member", http.MethodPut, "/v2/members/reader", `{"role_id":"` + p.readers + `"}`, http.StatusOK},
		{"remove a member", http.MethodDelete, "/v2/members/reader", "", http.StatusNoContent},
		{"delete a role no member holds", http.MethodDelete, "/v2/roles/" + p.leads, "", http.StatusNoContent},
		{"remove nobody", http.MethodDelete, "/v2/members/stranger", "", http.StatusNotFound},
	} {
		t.Run("ACC-262 "+change.name, func(t *testing.T) {
			rec := p.bearer(change.method, change.path, p.managerKey, change.body)
			assert.Equal(t, change.want, rec.Code, rec.Body.String())
		})
	}

	t.Run("ACC-262 a bulk request keeps its other items", func(t *testing.T) {
		rec := p.bearer(http.MethodPost, "/v2/members/bulk-assign", p.managerKey,
			`{"items":[{"user_id":"target","role_id":"`+p.readers+`"},{"user_id":"reader","role_id":"`+p.readers+`"}]}`)
		require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
		held := `SELECT count(*) FROM project_member_roles WHERE project_id = $1 AND user_id = $2 AND role_id = $3`
		assert.Equal(t, 1, p.count(t, held, p.id, "target", p.owners))
		assert.Equal(t, 1, p.count(t, held, p.id, "reader", p.readers))
	})
}
