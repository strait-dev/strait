//go:build integration

package rest

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/config"
	"strait/internal/domain"
	"strait/internal/publicid/publicidtest"
	"strait/internal/testutil"
)

// creatorAPI is a server under the application role that takes the session tokens of a dashboard, and an organization
// with an owner, an admin and a member.
type creatorAPI struct {
	appRoleAPI

	issuer sessIssuer
	orgID  string
}

func newCreatorAPI(t *testing.T) creatorAPI {
	t.Helper()
	issuer := newSessIssuer(t)
	f := creatorAPI{appRoleAPI: newAppRoleAPIWith(t, func(c *config.Config) {
		c.SessionJWKSURL, c.SessionIssuer, c.SessionAudience = issuer.server.URL, "https://dashboard.test", "strait-session"
	}), issuer: issuer, orgID: "org-" + testutil.ID("creators")}
	for user, role := range map[string]domain.OrgRole{"owner": domain.OrgRoleOwner, "manager": domain.OrgRoleAdmin, "member": domain.OrgRoleMember} {
		w := f.internal(http.MethodPut, "/v2/instance/organizations/"+f.orgID+"/members/"+user, "", memberBody(string(role)))
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	}
	return f
}

func (f creatorAPI) as(t *testing.T, user, projectID, method, path, body string) *httptest.ResponseRecorder {
	t.Helper()
	request := sessRequest(f.issuer.signFor(t, user, time.Now(), ""), method, path, body)
	request.Header.Set("X-Project-Id", projectID)
	w := httptest.NewRecorder()
	publicidtest.Customer(f.srv).ServeHTTP(w, request)
	return w
}

func (f creatorAPI) body(name string) string {
	return `{"organization_id":"` + f.orgID + `","name":"` + name + `"}`
}

func createdProject(t *testing.T, w *httptest.ResponseRecorder) Project {
	t.Helper()
	require.Equal(t, http.StatusCreated, w.Code, w.Body.String())
	var project Project
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &project))
	return project
}

// Who creates a project is its admin at once, and the project and the role are stored together.
func TestCreateProject_TheCreatorIsItsAdmin(t *testing.T) {
	f := newCreatorAPI(t)
	const admins = `SELECT count(*) FROM project_member_roles m JOIN project_roles r ON r.id = m.role_id
		WHERE m.project_id = $1 AND m.user_id = $2 AND r.name = 'admin' AND r.is_system`
	me := func(t *testing.T, user, projectID string) Me {
		t.Helper()
		w := f.as(t, user, projectID, http.MethodGet, "/v2/me", "")
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		var got Me
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), &got))
		return got
	}

	first := createdProject(t, f.as(t, "owner", "", http.MethodPost, "/v2/projects", f.body("First one")))

	t.Run("an owner with no project", func(t *testing.T) {
		got := me(t, "owner", first.ID)
		assert.Equal(t, "admin", got.Role.Name)
		assert.Equal(t, []string{domain.PermissionAll}, got.Permissions)
		assert.Equal(t, http.StatusOK, f.as(t, "owner", first.ID, http.MethodGet, "/v2/jobs", "").Code)
	})
	t.Run("an organization admin who has another project open", func(t *testing.T) {
		second := createdProject(t, f.as(t, "manager", first.ID, http.MethodPost, "/v2/projects", f.body("First one")))
		assert.Equal(t, "first-one-2", second.Slug, "the slugs of the organization are seen, not only those of the open project")
		assert.Equal(t, 1, f.count(t, admins, second.ID, "manager"))

		taken := f.as(t, "manager", first.ID, http.MethodPost, "/v2/projects", `{"organization_id":"`+f.orgID+`","name":"Again","slug":"first-one"}`)
		assert.Equal(t, http.StatusConflict, taken.Code, taken.Body.String())
	})
	t.Run("a project that was deleted comes back with its creator as admin", func(t *testing.T) {
		old := createdProject(t, f.as(t, "owner", "", http.MethodPost, "/v2/projects", f.body("Comes back")))
		gone := f.as(t, "owner", old.ID, http.MethodDelete, "/v2/projects/"+old.ID, "")
		require.Equal(t, http.StatusNoContent, gone.Code, gone.Body.String())

		back := createdProject(t, f.as(t, "manager", "", http.MethodPost, "/v2/projects", f.body("Comes back")))

		assert.Equal(t, old.ID, back.ID)
		assert.Equal(t, 1, f.count(t, admins, back.ID, "manager"))
	})
	t.Run("the internal secret that names a member, and nobody", func(t *testing.T) {
		named := authedRequest(http.MethodPost, "/v2/projects", f.body("Named"))
		named.Header.Set("X-Actor-Id", "member")
		w := httptest.NewRecorder()
		publicidtest.Customer(f.srv).ServeHTTP(w, named)
		assert.Equal(t, 1, f.count(t, admins, createdProject(t, w).ID, "member"))

		bare := createdProject(t, f.internal(http.MethodPost, "/v2/projects", "", f.body("Bare")))
		assert.Zero(t, f.count(t, `SELECT count(*) FROM project_member_roles WHERE project_id = $1`, bare.ID))
	})

	// The server writes the rest of the Record before it ends.
	f.srv.Close()
	for _, action := range []string{domain.AuditActionPermissionGranted, domain.AuditActionProjectCreated} {
		assert.Equal(t, 1, f.count(t, `SELECT count(*) FROM record_entries WHERE project_id = $1 AND actor_id = 'owner' AND action = $2`, first.ID, action), action)
	}
}

func TestCreateProject_WhoMayNot(t *testing.T) {
	f := newCreatorAPI(t)
	project := createdProject(t, f.as(t, "owner", "", http.MethodPost, "/v2/projects", f.body("Home")))
	key := f.as(t, "owner", project.ID, http.MethodPost, "/v2/api-keys", `{"name":"k","scopes":["projects:manage"],"expires_in_days":1}`)
	require.Equal(t, http.StatusCreated, key.Code, key.Body.String())
	var made CreateAPIKeyResponse
	require.NoError(t, json.Unmarshal(key.Body.Bytes(), &made))
	byKey := httptest.NewRecorder()
	publicidtest.Customer(f.srv).ServeHTTP(byKey, sessRequest(made.Key, http.MethodPost, "/v2/projects", f.body("By a key")))
	byStranger := authedRequest(http.MethodPost, "/v2/projects", f.body("For a stranger"))
	byStranger.Header.Set("X-Actor-Id", "stranger")
	forStranger := httptest.NewRecorder()
	publicidtest.Customer(f.srv).ServeHTTP(forStranger, byStranger)

	for name, c := range map[string]struct {
		answer *httptest.ResponseRecorder
		want   int
	}{
		"a key with projects:manage":                         {byKey, http.StatusForbidden},
		"a plain member":                                     {f.as(t, "member", "", http.MethodPost, "/v2/projects", f.body("By a member")), http.StatusForbidden},
		"a person outside the organization":                  {f.as(t, "stranger", "", http.MethodPost, "/v2/projects", f.body("By a stranger")), http.StatusNotFound},
		"the internal secret for one who is no member of it": {forStranger, http.StatusBadRequest},
	} {
		assert.Equal(t, c.want, c.answer.Code, "%s: %s", name, c.answer.Body)
	}
	assert.Equal(t, 1, f.count(t, `SELECT count(*) FROM projects`), "a refused create leaves nothing behind")
}

// The operator makes the first key of a project on a server without the dashboard, under the rules of the project.
func TestCreateInstanceAPIKey(t *testing.T) {
	f := newCreatorAPI(t)
	project := createdProject(t, f.internal(http.MethodPost, "/v2/projects", "", f.body("Headless")))
	path := "/v2/instance/projects/" + project.ID + "/api-keys"

	w := f.internal(http.MethodPost, path, "", `{"name":"first","scopes":["jobs:read"],"expires_in_days":1}`)
	require.Equal(t, http.StatusCreated, w.Code, w.Body.String())
	var made CreateAPIKeyResponse
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &made))
	assert.Equal(t, project.ID, made.ProjectID)
	use := httptest.NewRecorder()
	publicidtest.Customer(f.srv).ServeHTTP(use, sessRequest(made.Key, http.MethodGet, "/v2/jobs", ""))
	assert.Equal(t, http.StatusOK, use.Code, use.Body.String())

	for name, c := range map[string]struct {
		path, body string
		want       int
	}{
		"no scopes":             {path, `{"name":"x","expires_in_days":1}`, http.StatusBadRequest},
		"no end":                {path, `{"name":"x","scopes":["jobs:read"]}`, http.StatusBadRequest},
		"a scope of no name":    {path, `{"name":"x","scopes":["jobs:fly"],"expires_in_days":1}`, http.StatusBadRequest},
		"a lifetime of nothing": {path, `{"name":"x","scopes":["jobs:read"],"expires_in_days":0}`, http.StatusUnprocessableEntity},
		"no such project":       {"/v2/instance/projects/" + domain.NewIDString() + "/api-keys", `{"name":"x","scopes":["jobs:read"],"expires_in_days":1}`, http.StatusNotFound},
	} {
		w := f.internal(http.MethodPost, c.path, "", c.body)
		assert.Equal(t, c.want, w.Code, "%s: %s", name, w.Body)
	}
	byPerson := f.as(t, "owner", project.ID, http.MethodPost, path, `{"name":"x","scopes":["jobs:read"],"expires_in_days":1}`)
	assert.Equal(t, http.StatusNotFound, byPerson.Code, "the operator's routes do not exist for a person")
	assert.Equal(t, http.StatusOK, f.internal(http.MethodPost, "/v2/instance/projects/"+project.ID+"/suspend", "", "").Code)
	suspended := f.internal(http.MethodPost, path, "", `{"name":"x","scopes":["jobs:read"]}`)
	assert.Equal(t, http.StatusForbidden, suspended.Code, suspended.Body.String())

	f.srv.Close()
	assert.Equal(t, 1, f.count(t, `SELECT count(*) FROM record_entries
		WHERE project_id = $1 AND action = $2 AND subject_id = $3 AND data->>'authenticated_with' = 'internal_secret'`,
		project.ID, domain.AuditActionAPIKeyCreated, made.ID))
	assert.Equal(t, 1, f.count(t, `SELECT count(*) FROM api_keys WHERE project_id = $1`, project.ID))
}
