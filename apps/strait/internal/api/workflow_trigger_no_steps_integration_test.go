//go:build integration

package api

import (
	"context"
	"encoding/json"
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/testutil"
)

// A workflow with no steps is a state of the workflow the trigger refuses, as it
// refuses a disabled one: the caller is told why and no run is created.
func TestTriggerWorkflowWithNoSteps(t *testing.T) {
	ctx := context.Background()
	api := newDispatchAPI(t)
	projectID := testutil.ID("no-steps")
	require.NoError(t, api.admin.CreateProject(ctx, &domain.Project{ID: projectID, OrgID: "org-no-steps", Name: "no steps"}))

	t.Run("REST-441 a trigger of a workflow with no steps answers 409", func(t *testing.T) {
		rec := api.internal(http.MethodPost, "/v1/workflows", projectID,
			`{"project_id":"`+projectID+`","name":"empty","slug":"empty"}`)
		require.Equal(t, http.StatusCreated, rec.Code, rec.Body.String())
		workflowID := jsonField(t, rec.Body.String(), "id")

		rec = api.internal(http.MethodPost, "/v1/workflows/"+workflowID+"/trigger", projectID, `{"project_id":"`+projectID+`"}`)

		require.Equal(t, http.StatusConflict, rec.Code, rec.Body.String())
		var answer struct {
			Error struct {
				Code    string `json:"code"`
				Message string `json:"message"`
			} `json:"error"`
		}
		require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &answer), rec.Body.String())
		assert.Equal(t, "conflict", answer.Error.Code)
		assert.Equal(t, "workflow has no steps", answer.Error.Message)
		assert.Zero(t, api.count(t, `SELECT count(*) FROM workflow_runs WHERE workflow_id = $1`, workflowID))
	})
}
