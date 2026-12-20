//go:build integration

package rest

import (
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/testutil"
)

func TestREST588_OneDeployment(t *testing.T) {
	a := newAreaRoutes(t)
	insert := func(environment string) string {
		id := domain.NewIDString()
		a.exec(t, `INSERT INTO deployment_versions (id, project_id, environment_id, environment, runtime, artifact_uri, canary_duration)
			VALUES ($1, $2, NULLIF($3, '')::uuid, 'staging', 'node', 'oci://app', interval '90 seconds')`, id, a.project, environment)
		return "/v2/deployments/" + public(domain.IDPrefixDeployment, id)
	}
	whole, staged := insert(""), insert(a.env)
	reader, bound := a.key(t, a.project, "", domain.PermissionDeploymentsRead), a.key(t, a.project, a.env, domain.PermissionDeploymentsRead)
	stranger, other := a.key(t, a.theirs, "", domain.PermissionDeploymentsRead), a.key(t, a.project, "", domain.PermissionJobsRead)

	assert.Equal(t, []int{200, 404, 404, 403}, a.statuses(http.MethodGet, whole, "", reader, bound, stranger, other))
	assert.Equal(t, []int{200, 200, 404, 403}, a.statuses(http.MethodGet, staged, "", reader, bound, stranger, other))
	one := answered[DeploymentResponse](t, a.bearer(http.MethodGet, staged, reader, ""), http.StatusOK)
	assert.Equal(t, staged, "/v2/deployments/"+one.ID)
	assert.Equal(t, public(domain.IDPrefixProject, a.project), one.ProjectID)
	assert.Equal(t, new(int64(90)), one.CanaryDurationSecs)
	assert.Empty(t, one.ReplacedDeploymentID)
}

func TestREST588_OneAPIKey(t *testing.T) {
	a := newAreaRoutes(t)
	manage := a.key(t, a.project, "", domain.PermissionAPIKeysManage)
	named := a.internal(http.MethodPost, "/v2/api-keys", a.project,
		`{"project_id":"`+a.project+`","name":"staging","environment_id":"`+a.env+`","expires_in_days":1,"scopes":["jobs:read"]}`)
	made := answered[CreateAPIKeyResponse](t, named, http.StatusCreated)
	id, err := uuidOf(domain.IDPrefixAPIKey, made.ID)
	require.NoError(t, err)
	path := "/v2/api-keys/" + public(domain.IDPrefixAPIKey, id)

	rec := a.bearer(http.MethodGet, path, manage, "")
	assert.NotContains(t, rec.Body.String(), made.Key)
	one := answered[APIKey](t, rec, http.StatusOK)
	assert.Equal(t, public(domain.IDPrefixAPIKey, id), one.ID)
	assert.Equal(t, public(domain.IDPrefixEnvironment, a.env), one.EnvironmentID)
	assert.Equal(t, []string{"jobs:read"}, one.Scopes)
	assert.Equal(t, made.KeyPrefix, one.KeyPrefix)
	assert.Empty(t, one.ReplacedByKeyID)

	// A key bound to one environment never holds api-keys:manage.
	stranger, bound := a.key(t, a.theirs, "", domain.PermissionAPIKeysManage), a.key(t, a.project, a.env, domain.PermissionJobsRead)
	assert.Equal(t, []int{404, 403}, a.statuses(http.MethodGet, path, "", stranger, bound))
}

func TestREST588_OneMember(t *testing.T) {
	a := newAreaRoutes(t)
	role := domain.NewIDString()
	a.exec(t, `INSERT INTO project_roles (id, project_id, name) VALUES ($1, $2, 'r')`, role, a.project)
	a.exec(t, `INSERT INTO project_member_roles (project_id, user_id, role_id) VALUES ($1, 'ana', $2)`, a.project, role)
	manage, stranger := a.key(t, a.project, "", domain.PermissionRBACManage), a.key(t, a.theirs, "", domain.PermissionRBACManage)
	// A key bound to one environment never holds rbac:manage.
	bound := a.key(t, a.project, a.env, domain.PermissionJobsRead)

	one := answered[MemberResponse](t, a.bearer(http.MethodGet, "/v2/members/ana", manage, ""), http.StatusOK)
	assert.Equal(t, "ana", one.UserID)
	assert.Equal(t, public(domain.IDPrefixRole, role), one.RoleID)
	assert.Equal(t, public(domain.IDPrefixProject, a.project), one.ProjectID)
	assert.Equal(t, []int{404, 403}, a.statuses(http.MethodGet, "/v2/members/ana", "", stranger, bound))
	assert.Equal(t, "member not found", refusal(t, a.bearer(http.MethodGet, "/v2/members/bo", manage, ""), http.StatusNotFound))
}

func TestREST588_ProjectIsRenamed(t *testing.T) {
	a := newAreaRoutes(t)
	manage, stranger := a.key(t, a.project, "", domain.PermissionProjectsManage), a.key(t, a.theirs, "", domain.PermissionProjectsManage)
	// A key bound to one environment never holds projects:manage.
	bound, reader := a.key(t, a.project, a.env, domain.PermissionProjectsRead), a.key(t, a.project, "", domain.PermissionProjectsRead)
	path := "/v2/projects/" + public(domain.IDPrefixProject, a.project)
	name := func() string {
		var name string
		require.NoError(t, a.db.Pool.QueryRow(t.Context(), `SELECT name FROM projects WHERE id = $1`, a.project).Scan(&name))
		return name
	}
	was, err := a.admin.GetProject(t.Context(), testutil.AccessProjectScope(a.project))
	require.NoError(t, err)

	for _, code := range a.statuses(http.MethodPatch, path, `{"name":"Taken"}`, stranger, bound, reader) {
		assert.Contains(t, []int{http.StatusForbidden, http.StatusNotFound}, code)
	}
	assert.Equal(t, was.Name, name())
	for range 2 {
		shown := answered[Project](t, a.bearer(http.MethodPatch, path, manage, `{"name":"Orders"}`), http.StatusOK)
		assert.Equal(t, "Orders", shown.Name)
		assert.Equal(t, was.Slug, shown.Slug)
		assert.Equal(t, public(domain.IDPrefixProject, a.project), shown.ID)
	}
	assert.Equal(t, "Orders", answered[Project](t, a.bearer(http.MethodPatch, path, manage, `{}`), http.StatusOK).Name)
	assert.Equal(t, "Orders", name())
	assert.Equal(t, 1, a.entries(t, domain.AuditActionProjectRenamed, a.project))
	for body, code := range map[string]int{`{"name":null}`: 400, `{"name":"a"}`: 422, `{"slug":"other"}`: 422} {
		rec := a.bearer(http.MethodPatch, path, manage, body)
		assert.Equal(t, code, rec.Code, "%s: %s", body, rec.Body.String())
	}
}
