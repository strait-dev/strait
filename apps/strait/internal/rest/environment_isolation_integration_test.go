//go:build integration

package rest

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/publicid/publicidtest"
	"strait/internal/store"
	"strait/internal/testutil"
)

// bearer sends a request authenticated by an API key.
func (a appRoleAPI) bearer(method, path, key, body string) *httptest.ResponseRecorder {
	req := httptest.NewRequestWithContext(context.Background(), method, path, strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+key)
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	rec := httptest.NewRecorder()
	publicidtest.Customer(a.srv).ServeHTTP(rec, req)
	return rec
}

// TestBoundKeysStayInTheirEnvironment drives the routes over the rows of one
// environment with a key of that environment, which pins what it creates, and a
// key of another, which neither reads nor writes it.
func TestBoundKeysStayInTheirEnvironment(t *testing.T) {
	ctx := context.Background()
	api := newAppRoleAPI(t)

	projectID := testutil.ID("bound-keys")
	require.NoError(t, api.admin.CreateProject(ctx, &domain.Project{ID: projectID, OrgID: "org-bound-keys", Name: "bound"}))
	project, err := store.NewProjectScope(projectID)
	require.NoError(t, err)

	key := func(t *testing.T, name string) (environmentID, secret string) {
		t.Helper()
		env := &domain.Environment{Name: name, Slug: name}
		require.NoError(t, api.admin.CreateEnvironment(ctx, project, env))
		body, err := json.Marshal(map[string]any{
			"project_id": projectID, "name": name, "environment_id": env.ID, "expires_in_days": 1,
			"scopes": []string{
				domain.PermissionJobsRead, domain.PermissionJobsWrite, domain.PermissionRunsRead, domain.PermissionRunsWrite,
				domain.PermissionPipelinesRead, domain.PermissionPipelinesWrite,
				domain.PermissionDeploymentsRead, domain.PermissionDeploymentsWrite, domain.PermissionWorkersRead,
				domain.PermissionNotificationsRead, domain.PermissionNotificationsWrite,
			},
		})
		require.NoError(t, err)
		rec := api.internal(http.MethodPost, "/v2/api-keys", projectID, string(body))
		require.Equal(t, http.StatusCreated, rec.Code, rec.Body.String())
		var created CreateAPIKeyResponse
		require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &created))
		return env.ID, created.Key
	}
	stagingID, staging := key(t, "staging")
	_, production := key(t, "production")

	// created sends a create with the staging key and returns the new row's id.
	created := func(t *testing.T, path string, body any) string {
		t.Helper()
		raw, err := json.Marshal(body)
		require.NoError(t, err)
		rec := api.bearer(http.MethodPost, path, staging, string(raw))
		require.Equal(t, http.StatusCreated, rec.Code, rec.Body.String())
		var row struct {
			ID string `json:"id"`
		}
		require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &row))
		require.NotEmpty(t, row.ID)
		return row.ID
	}

	job := testutil.BuildJob(&testutil.JobOpts{ProjectID: &projectID})
	job.EnvironmentID = stagingID
	require.NoError(t, api.admin.CreateJob(ctx, job))
	pipeline := created(t, "/v2/pipelines", map[string]any{
		"project_id": projectID, "name": "staged", "slug": "staged",
		"steps": []map[string]any{{"step_ref": "one", "job_id": job.ID}},
	})
	run := &domain.PipelineRun{ID: testutil.ID("bound-keys-run"), PipelineID: pipeline, ProjectID: projectID, Status: domain.WfStatusRunning, TriggeredBy: domain.TriggerManual}
	require.NoError(t, api.admin.CreatePipelineRun(ctx, run))
	channel := created(t, "/v2/notification-channels", map[string]any{
		"name": "staged", "channel_type": "webhook", "config": map[string]any{"url": "https://example.com/hook"},
	})
	deployment := created(t, "/v2/deployments", map[string]any{
		"project_id": projectID, "environment": "staging", "runtime": "go", "artifact_uri": "s3://bucket/app",
	})
	require.NoError(t, api.admin.RegisterWorker(ctx, &domain.Worker{
		ID: "staged-worker", ProjectID: projectID, EnvironmentID: stagingID, QueueName: "default", Status: domain.WorkerStatusActive,
	}))

	t.Run("DB-050 what a bound key creates is pinned to its environment", func(t *testing.T) {
		for table, id := range map[string]string{"pipelines": pipeline, "notification_channels": channel, "deployment_versions": deployment} {
			assert.Equal(t, 1, api.count(t, `SELECT count(*) FROM `+table+` WHERE id = $1 AND environment_id = $2`, id, stagingID), table)
		}
	})

	mutation := `{"project_id":"` + projectID + `","environment":"staging"}`
	byID := []struct{ method, path, body string }{
		{http.MethodGet, "/v2/pipelines/" + pipeline, ""},
		{http.MethodGet, "/v2/pipelines/" + pipeline + "/versions", ""},
		{http.MethodDelete, "/v2/pipelines/" + pipeline, ""},
		{http.MethodGet, "/v2/runs/" + run.ID, ""},
		{http.MethodGet, "/v2/runs/" + run.ID + "/steps", ""},
		{http.MethodPost, "/v2/runs/" + run.ID + "/cancel", ""},
		{http.MethodGet, "/v2/notification-channels/" + channel, ""},
		{http.MethodPatch, "/v2/notification-channels/" + channel, `{"name":"taken"}`},
		{http.MethodDelete, "/v2/notification-channels/" + channel, ""},
		{http.MethodPost, "/v2/deployments/" + deployment + "/finalize", mutation},
		{http.MethodPost, "/v2/deployments/" + deployment + "/promote", mutation},
		{http.MethodGet, "/v2/workers/staged-worker", ""},
		{http.MethodGet, "/v2/workers/staged-worker/tasks", ""},
	}
	t.Run("DB-050 a key of another environment finds none of them by id", func(t *testing.T) {
		for _, req := range byID {
			rec := api.bearer(req.method, req.path, production, req.body)
			assert.Equal(t, http.StatusNotFound, rec.Code, "%s %s: %s", req.method, req.path, rec.Body.String())
		}
		assert.Equal(t, 1, api.count(t, `SELECT count(*) FROM notification_channels WHERE id = $1 AND name = 'staged'`, channel))
		assert.Equal(t, 1, api.count(t, `SELECT count(*) FROM deployment_versions WHERE id = $1 AND status = 'draft'`, deployment))
		assert.Equal(t, 1, api.count(t, `SELECT count(*) FROM pipelines WHERE id = $1`, pipeline))
	})

	lists := map[string]string{
		"/v2/pipelines":             pipeline,
		"/v2/runs":                  run.ID,
		"/v2/pipelines/export":      pipeline,
		"/v2/jobs/export":           job.ID,
		"/v2/notification-channels": channel,
		"/v2/deployments":           deployment,
		"/v2/workers":               "staged-worker",
	}
	for path, id := range lists {
		t.Run("DB-050 list "+path, func(t *testing.T) {
			own := api.bearer(http.MethodGet, path, staging, "")
			require.Equal(t, http.StatusOK, own.Code, own.Body.String())
			assert.Contains(t, own.Body.String(), id, "its own environment lists it")
			other := api.bearer(http.MethodGet, path, production, "")
			require.Equal(t, http.StatusOK, other.Code, other.Body.String())
			assert.NotContains(t, other.Body.String(), id)
		})
	}

	t.Run("DB-050 its own key reads them by id", func(t *testing.T) {
		for _, req := range byID {
			if req.method != http.MethodGet {
				continue
			}
			rec := api.bearer(req.method, req.path, staging, "")
			assert.Equal(t, http.StatusOK, rec.Code, "%s: %s", req.path, rec.Body.String())
		}
	})

	// The same writes, by the owner, show that each refusal above was about the
	// environment and not about the route or the body.
	t.Run("DB-050 its own key writes them", func(t *testing.T) {
		for _, req := range byID {
			if req.method == http.MethodGet || req.path == "/v2/pipelines/"+pipeline {
				continue
			}
			rec := api.bearer(req.method, req.path, staging, req.body)
			assert.Less(t, rec.Code, http.StatusMultipleChoices, "%s %s: %s", req.method, req.path, rec.Body.String())
		}
	})
}
