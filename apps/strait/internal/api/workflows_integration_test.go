//go:build integration

package api

import (
	"context"
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/testutil"
)

// TestWorkflowSlugTaken guards the three writes that can claim a slug another
// workflow of the project holds: each answers a conflict and saves nothing.
func TestWorkflowSlugTaken(t *testing.T) {
	ctx := context.Background()
	api := newAppRoleAPI(t)

	projectID := testutil.ID("workflow-slugs")
	require.NoError(t, api.admin.CreateProject(ctx, &domain.Project{ID: projectID, OrgID: "org-workflow-slugs", Name: "slugs"}))
	source, taken, copied := "source", "taken", "source-copy"
	wf := testutil.MustCreateWorkflow(t, ctx, api.admin, &testutil.WorkflowOpts{ProjectID: &projectID, Slug: &source})
	other := testutil.MustCreateWorkflow(t, ctx, api.admin, &testutil.WorkflowOpts{ProjectID: &projectID, Slug: &taken})
	workflows := func(slug string) int {
		return api.count(t, `SELECT COUNT(*) FROM workflows WHERE project_id = $1 AND slug = $2`, projectID, slug)
	}

	t.Run("PIPE-026 a second clone under the default slug conflicts", func(t *testing.T) {
		path := "/v1/workflows/" + wf.ID + "/clone"
		first := api.internal(http.MethodPost, path, projectID, `{}`)
		require.Equal(t, http.StatusCreated, first.Code, first.Body.String())

		second := api.internal(http.MethodPost, path, projectID, `{}`)
		assert.Equal(t, http.StatusConflict, second.Code, second.Body.String())
		assert.Contains(t, second.Body.String(), copied)
		assert.Equal(t, 1, workflows(copied))
	})

	t.Run("PIPE-001 creating under a taken slug conflicts", func(t *testing.T) {
		rec := api.internal(http.MethodPost, "/v1/workflows", projectID,
			`{"project_id":"`+projectID+`","name":"again","slug":"`+taken+`"}`)
		assert.Equal(t, http.StatusConflict, rec.Code, rec.Body.String())
		assert.Equal(t, 1, workflows(taken))
	})

	t.Run("PIPE-001 renaming onto a taken slug conflicts", func(t *testing.T) {
		rec := api.internal(http.MethodPatch, "/v1/workflows/"+wf.ID, projectID, `{"slug":"`+other.Slug+`"}`)
		assert.Equal(t, http.StatusConflict, rec.Code, rec.Body.String())
		assert.Equal(t, 1, workflows(source))
	})
}
