//go:build integration

package rest

import (
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

// addWorkflow registers a workflow of one code version, in one environment or in none.
func (a *areaRoutes) addWorkflow(t *testing.T, project, environment, slug string) (id, version string) {
	t.Helper()
	id, version = domain.NewIDString(), domain.NewIDString()
	a.exec(t, `INSERT INTO workflows (id, project_id, environment_id, slug) VALUES ($1, $2, NULLIF($3, '')::uuid, $4)`, id, project, environment, slug)
	a.addWorkflowVersion(t, project, id, version, "v1")
	a.exec(t, `UPDATE workflows SET current_version_id = $2 WHERE id = $1`, id, version)
	return id, version
}

func (a *areaRoutes) addWorkflowVersion(t *testing.T, project, workflow, id, code string) {
	t.Helper()
	a.exec(t, `INSERT INTO workflow_versions (id, project_id, workflow_id, code_version, definition_hash, name, max_attempts,
			dispatch_mode, queue_name, protocol_version, input_schema)
		VALUES ($1, $2, $3, $4, sha256($4::text::bytea), 'wf', 3, 'worker', 'default', '1.0', '{"type":"object"}')`, id, project, workflow, code)
}

func workflowPath(id string) string { return "/v2/workflows/" + public(domain.IDPrefixWorkflow, id) }

func TestREST587_WorkflowsAreListedTurnedOffAndArchived(t *testing.T) {
	a := newAreaRoutes(t)
	id, version := a.addWorkflow(t, a.project, "", "orders")
	newer := domain.NewIDString()
	a.addWorkflowVersion(t, a.project, id, newer, "v2")
	key := a.key(t, a.project, "", domain.PermissionWorkflowsRead, domain.PermissionWorkflowsWrite, domain.PermissionWorkflowsTrigger)
	running := a.run(t, domain.RunKindWorkflow)
	list := func(query string) Page[WorkflowResponse] {
		return answered[Page[WorkflowResponse]](t, a.bearer(http.MethodGet, "/v2/workflows"+query, key, ""), http.StatusOK)
	}
	slugs := func(query string) []string {
		var found []string
		for _, w := range list(query).Data {
			found = append(found, w.Slug)
		}
		return found
	}
	trigger := func() int {
		return a.bearer(http.MethodPost, workflowPath(id)+"/trigger", key, `{"payload":{}}`).Code
	}

	assert.Equal(t, []string{"orders", a.workflow}, slugs(""))
	first := list("?limit=1")
	require.Len(t, first.Data, 1)
	require.True(t, first.HasMore)
	shown := first.Data[0]
	assert.Equal(t, public(domain.IDPrefixWorkflow, id), shown.ID)
	require.NotNil(t, shown.CurrentVersion)
	assert.Equal(t, public(domain.IDPrefixWorkflowVersion, version), shown.CurrentVersion.ID)
	assert.Equal(t, []string{a.workflow}, slugs("?limit=1&cursor="+*first.NextCursor))

	// What is sent twice changes one time, and leaves one entry. A body that sends nothing changes nothing.
	for range 2 {
		off := answered[WorkflowResponse](t, a.bearer(http.MethodPatch, workflowPath(id), key, `{"enabled":false}`), http.StatusOK)
		assert.False(t, off.Enabled)
	}
	assert.False(t, answered[WorkflowResponse](t, a.bearer(http.MethodPatch, workflowPath(id), key, `{}`), http.StatusOK).Enabled)
	assert.Equal(t, 1, a.entries(t, domain.AuditActionWorkflowUpdated, id))
	assert.Equal(t, http.StatusConflict, trigger())
	assert.Equal(t, []string{"orders"}, slugs("?enabled=false"))
	assert.Equal(t, []string{a.workflow}, slugs("?enabled=true"))
	assert.Equal(t, http.StatusBadRequest, a.bearer(http.MethodPatch, workflowPath(id), key, `{"enabled":null}`).Code)
	answered[WorkflowResponse](t, a.bearer(http.MethodPatch, workflowPath(id), key, `{"enabled":true}`), http.StatusOK)

	for range 2 {
		archived := answered[WorkflowResponse](t, a.bearer(http.MethodPost, workflowPath(id)+"/archive", key, ""), http.StatusOK)
		assert.NotNil(t, archived.ArchivedAt)
	}
	assert.Equal(t, 1, a.entries(t, domain.AuditActionWorkflowArchived, id))
	assert.Equal(t, http.StatusConflict, trigger())
	assert.Equal(t, []string{"orders"}, slugs("?archived=true"))
	assert.Equal(t, []string{a.workflow}, slugs("?archived=false"))
	for range 2 {
		back := answered[WorkflowResponse](t, a.bearer(http.MethodPost, workflowPath(id)+"/unarchive", key, ""), http.StatusOK)
		assert.Nil(t, back.ArchivedAt)
	}
	assert.Equal(t, 1, a.entries(t, domain.AuditActionWorkflowUnarchived, id))
	assert.Equal(t, http.StatusCreated, trigger())

	// A run that goes on is not touched by what is done to its workflow.
	for _, path := range []string{"", "/archive"} {
		method, body := http.MethodPatch, `{"enabled":false}`
		if path != "" {
			method, body = http.MethodPost, ""
		}
		answered[WorkflowResponse](t, a.bearer(method, workflowPath(a.workflow)+path, key, body), http.StatusOK)
	}
	assert.Equal(t, 1, a.count(t, `SELECT count(*) FROM runs WHERE id = $1 AND state = 'queued'`, running))

	assert.Equal(t, http.StatusBadRequest, a.bearer(http.MethodGet, "/v2/workflows?enabled=maybe", key, "").Code)
}

func TestREST587_WorkflowVersions(t *testing.T) {
	a := newAreaRoutes(t)
	id, version := a.addWorkflow(t, a.project, "", "orders")
	newer := domain.NewIDString()
	a.addWorkflowVersion(t, a.project, id, newer, "v2")
	key := a.key(t, a.project, "", domain.PermissionWorkflowsRead)
	path := workflowPath(id) + "/versions"

	page := answered[Page[WorkflowVersionResponse]](t, a.bearer(http.MethodGet, path+"?limit=1", key, ""), http.StatusOK)
	require.Len(t, page.Data, 1)
	assert.Equal(t, "v2", page.Data[0].CodeVersion)
	require.True(t, page.HasMore)
	page = answered[Page[WorkflowVersionResponse]](t, a.bearer(http.MethodGet, path+"?limit=1&cursor="+*page.NextCursor, key, ""), http.StatusOK)
	require.Len(t, page.Data, 1)
	assert.False(t, page.HasMore)

	one := answered[WorkflowVersionDetail](t, a.bearer(http.MethodGet, path+"/"+page.Data[0].ID, key, ""), http.StatusOK)
	assert.Equal(t, page.Data[0], one.WorkflowVersionResponse)
	assert.Equal(t, public(domain.IDPrefixWorkflowVersion, version), one.ID)
	assert.Equal(t, public(domain.IDPrefixWorkflow, id), one.WorkflowID)
	assert.JSONEq(t, `{"type":"object"}`, string(one.InputSchema))
	assert.Equal(t, "default", one.Queue)
	assert.Equal(t, 3, one.MaxAttempts)
	assert.Nil(t, one.RetryPolicy)
	assert.Zero(t, one.TimeoutSecs)

	// A registration counts in milliseconds, and the API in whole seconds.
	timed := domain.NewIDString()
	a.exec(t, `INSERT INTO workflow_versions (id, project_id, workflow_id, code_version, definition_hash, name, max_attempts,
			dispatch_mode, queue_name, protocol_version, retry, budget_ms, timeout_ms, run_timeout_ms)
		VALUES ($1, $2, $3, 'v3', decode(repeat('cd', 32), 'hex'), 'wf', 3, 'worker', 'default', '1.0',
			'{"max_attempts":3,"backoff":"fixed","initial_delay_secs":5}', 20000, 30001, 86400000)`, timed, a.project, id)
	one = answered[WorkflowVersionDetail](t, a.bearer(http.MethodGet, path+"/"+public(domain.IDPrefixWorkflowVersion, timed), key, ""), http.StatusOK)
	assert.Equal(t, &domain.RetryPolicy{Backoff: "fixed", InitialDelaySecs: 5}, one.RetryPolicy)
	assert.Equal(t, []int64{20, 31, 86400}, []int64{one.BudgetSecs, one.TimeoutSecs, one.RunTimeoutSecs})

	// The version of another workflow of the project is not one of this.
	other := workflowPath(a.workflow) + "/versions/" + one.ID
	assert.Equal(t, "workflow version not found", refusal(t, a.bearer(http.MethodGet, other, key, ""), http.StatusNotFound))
}

func TestREST587_WorkflowsStayInTheirProjectAndEnvironment(t *testing.T) {
	a := newAreaRoutes(t)
	id, version := a.addWorkflow(t, a.project, "", "orders")
	staged, _ := a.addWorkflow(t, a.project, a.env, "staged")
	scopes := []string{domain.PermissionWorkflowsRead, domain.PermissionWorkflowsWrite}
	stranger, bound := a.key(t, a.theirs, "", scopes...), a.key(t, a.project, a.env, scopes...)
	reader, triggerer := a.key(t, a.project, "", domain.PermissionWorkflowsRead), a.key(t, a.project, "", domain.PermissionWorkflowsTrigger)

	versions := workflowPath(id) + "/versions"
	for _, c := range []struct{ method, path, body string }{
		{http.MethodPatch, workflowPath(id), `{"enabled":false}`},
		{http.MethodPost, workflowPath(id) + "/archive", ""},
		{http.MethodPost, workflowPath(id) + "/unarchive", ""},
	} {
		assert.Equal(t, []int{404, 404, 403, 403}, a.statuses(c.method, c.path, c.body, stranger, bound, reader, triggerer), c.path)
	}
	for _, path := range []string{versions, versions + "/" + public(domain.IDPrefixWorkflowVersion, version)} {
		assert.Equal(t, []int{404, 404, 200, 403}, a.statuses(http.MethodGet, path, "", stranger, bound, reader, triggerer), path)
	}
	assert.Equal(t, []int{200, 200, 200, 403}, a.statuses(http.MethodGet, "/v2/workflows", "", stranger, bound, reader, triggerer))
	assert.Empty(t, answered[Page[WorkflowResponse]](t, a.bearer(http.MethodGet, "/v2/workflows", stranger, ""), http.StatusOK).Data)
	seen := answered[Page[WorkflowResponse]](t, a.bearer(http.MethodGet, "/v2/workflows", bound, ""), http.StatusOK).Data
	require.Len(t, seen, 1)
	assert.Equal(t, public(domain.IDPrefixWorkflow, staged), seen[0].ID)
	assert.Equal(t, public(domain.IDPrefixEnvironment, a.env), seen[0].EnvironmentID)
	answered[WorkflowResponse](t, a.bearer(http.MethodPost, workflowPath(staged)+"/archive", bound, ""), http.StatusOK)
	assert.Equal(t, 1, a.count(t, `SELECT count(*) FROM workflows WHERE id = $1 AND enabled AND archived_at IS NULL`, id))
}
