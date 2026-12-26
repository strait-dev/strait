//go:build integration

package rest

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

// A pipeline with no steps is a state of the pipeline the trigger refuses, as it
// refuses a disabled one: the caller is told why and no run is created.
func TestTriggerPipelineWithNoSteps(t *testing.T) {
	ctx := context.Background()
	api := newDispatchAPI(t)
	projectID := testutil.ID("no-steps")
	require.NoError(t, api.admin.CreateProject(ctx, &domain.Project{ID: projectID, OrgID: "org-no-steps", Name: "no steps"}))

	t.Run("REST-441 a trigger of a pipeline with no steps answers 409", func(t *testing.T) {
		rec := api.internal(http.MethodPost, "/v2/pipelines", projectID,
			`{"project_id":"`+projectID+`","name":"empty","slug":"empty"}`)
		require.Equal(t, http.StatusCreated, rec.Code, rec.Body.String())
		pipelineID := jsonField(t, rec.Body.String(), "id")

		rec = api.internal(http.MethodPost, "/v2/pipelines/"+pipelineID+"/trigger", projectID, `{"project_id":"`+projectID+`"}`)

		require.Equal(t, http.StatusConflict, rec.Code, rec.Body.String())
		var answer struct {
			Error struct {
				Code    string `json:"code"`
				Message string `json:"message"`
			} `json:"error"`
		}
		require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &answer), rec.Body.String())
		assert.Equal(t, "conflict", answer.Error.Code)
		assert.Equal(t, "pipeline has no steps", answer.Error.Message)
		assert.Zero(t, api.count(t, `SELECT count(*) FROM runs WHERE kind = 'pipeline' AND definition_id = $1`, pipelineID))
	})
}
