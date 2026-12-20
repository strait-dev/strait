//go:build integration

package rest

import (
	"context"
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/testutil"
)

// leaks are fragments of a constraint, a statement or a driver message. A client error from a
// refused statement says what was wrong with the request and nothing of how the server stores it.
var constraintLeaks = []string{
	"SQLSTATE", "constraint", "violates", "duplicate key", "pgx", "_key", "_fkey", "uuid:", "SELECT ", "INSERT ", "strait_app",
}

// writtenTables are the tables a request below can write. Each case compares the rows before and
// after, so a refused request that left a row behind is caught whichever table holds it.
var writtenTables = []string{
	"jobs", "job_versions", "job_groups", "project_roles", "event_sources", "event_subscriptions", "job_dependencies",
}

// writtenRows counts every row of the tables: the test database holds this one project.
func writtenRows(t *testing.T, api appRoleAPI) map[string]int {
	t.Helper()
	counts := make(map[string]int, len(writtenTables))
	for _, table := range writtenTables {
		counts[table] = api.count(t, `SELECT count(*) FROM `+table)
	}
	return counts
}

// TestConstraintRefusalsAreClientErrors sends each request whose statement the database refuses to the
// real server, as a deployment runs it, and checks the client error and that nothing was written. No
// handler maps these by hand: the first refusal of the request decides the answer.
func TestConstraintRefusalsAreClientErrors(t *testing.T) {
	ctx := context.Background()
	api := newConflictAPI(t)

	projectID := testutil.ID("constraint-refusal")
	require.NoError(t, api.admin.CreateProject(ctx, &domain.Project{ID: projectID, OrgID: "org-constraint-refusal", Name: "refusals"}))
	require.NoError(t, api.admin.SeedProjectSystemRoles(ctx, projectID))

	send := func(method, path, body string) (int, string) {
		rec := api.internal(method, path, projectID, body)
		return rec.Code, rec.Body.String()
	}
	create := func(path, body string) string {
		code, resp := send(http.MethodPost, path, body)
		require.Equal(t, http.StatusCreated, code, resp)
		return jsonField(t, resp, "id")
	}
	job := func(slug string) string {
		return create("/v2/jobs", `{"project_id":"`+projectID+`","name":"`+slug+`","slug":"`+slug+`","endpoint_url":"https://example.com/hook"}`)
	}

	jobA := job("job-a")
	jobB := job("job-b")
	groupA := create("/v2/job-groups", `{"project_id":"`+projectID+`","name":"group a","slug":"group-a"}`)
	groupB := create("/v2/job-groups", `{"project_id":"`+projectID+`","name":"group b","slug":"group-b"}`)
	create("/v2/roles", `{"name":"auditor","permissions":["jobs:read"]}`)
	sourceID := create("/v2/event-sources", `{"project_id":"`+projectID+`","name":"orders"}`)
	create("/v2/jobs/"+jobA+"/dependencies", `{"depends_on_job_id":"`+jobB+`"}`)
	create("/v2/event-triggers", `{"event_source_id":"`+sourceID+`","target":{"kind":"job","id":"`+jobA+`"}}`)

	const absent = "0190c7b2-0000-7000-8000-00000000dead"
	tests := []struct {
		name    string
		method  string
		path    string
		body    string
		want    int
		message string
	}{
		{
			name: "REST-221 a job group under a taken slug", method: http.MethodPost, path: "/v2/job-groups",
			body: `{"project_id":"` + projectID + `","name":"again","slug":"group-a"}`, want: http.StatusConflict,
		},
		{
			name: "REST-221 a role under a taken name", method: http.MethodPost, path: "/v2/roles",
			body: `{"name":"auditor","permissions":["jobs:read"]}`, want: http.StatusConflict,
		},
		{
			name: "REST-221 an event source under a taken name", method: http.MethodPost, path: "/v2/event-sources",
			body: `{"project_id":"` + projectID + `","name":"orders"}`, want: http.StatusConflict,
		},
		{
			name: "REST-221 a job clone under a taken slug", method: http.MethodPost, path: "/v2/jobs/" + jobA + "/clone",
			body: `{"name":"copy","slug":"job-b"}`, want: http.StatusConflict,
		},
		{
			name: "REST-221 a second dependency of the same pair", method: http.MethodPost, path: "/v2/jobs/" + jobA + "/dependencies",
			body: `{"depends_on_job_id":"` + jobB + `"}`, want: http.StatusConflict,
		},
		{
			name: "REST-221 a second subscription of the same target", method: http.MethodPost, path: "/v2/event-triggers",
			body: `{"event_source_id":"` + sourceID + `","target":{"kind":"job","id":"` + jobA + `"}}`, want: http.StatusConflict,
		},
		{
			name: "REST-221 a job in an environment that does not exist", method: http.MethodPost, path: "/v2/jobs",
			body: `{"project_id":"` + projectID + `","name":"ghost env","slug":"ghost-env","endpoint_url":"https://example.com/hook","environment_id":"` + absent + `"}`,
			want: http.StatusBadRequest,
		},
		{
			name: "REST-221 a job in a group that does not exist", method: http.MethodPost, path: "/v2/jobs",
			body: `{"project_id":"` + projectID + `","name":"ghost group","slug":"ghost-group","endpoint_url":"https://example.com/hook","job_group_id":"` + absent + `"}`,
			want: http.StatusBadRequest,
		},
		{
			name: "REST-221 a job renamed onto a taken slug", method: http.MethodPatch, path: "/v2/jobs/" + jobA,
			body: `{"slug":"job-b"}`, want: http.StatusConflict,
		},
		{
			name: "REST-221 a job group renamed onto a taken slug", method: http.MethodPatch, path: "/v2/job-groups/" + groupA,
			body: `{"slug":"group-b"}`, want: http.StatusConflict,
		},
	}
	_ = groupB

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			before := writtenRows(t, api)
			slugOfJobA := api.count(t, `SELECT count(*) FROM jobs WHERE id = $1 AND slug = 'job-a'`, jobA)
			slugOfGroupA := api.count(t, `SELECT count(*) FROM job_groups WHERE id = $1 AND slug = 'group-a'`, groupA)

			code, body := send(tt.method, tt.path, tt.body)

			assert.Equal(t, tt.want, code, body)
			for _, leak := range constraintLeaks {
				assert.NotContains(t, body, leak)
			}
			assert.Equal(t, before, writtenRows(t, api), "a refused request writes nothing")
			assert.Equal(t, slugOfJobA, api.count(t, `SELECT count(*) FROM jobs WHERE id = $1 AND slug = 'job-a'`, jobA))
			assert.Equal(t, slugOfGroupA, api.count(t, `SELECT count(*) FROM job_groups WHERE id = $1 AND slug = 'group-a'`, groupA))
		})
	}
}
