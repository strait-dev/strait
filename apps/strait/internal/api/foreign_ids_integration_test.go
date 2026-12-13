//go:build integration

package api

import (
	"context"
	"encoding/json"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
)

// TestAForeignIDAnswersAsAMissingOne pins that a route which reads what belongs
// to a resource answers 404 when the resource is not the caller's, and that the
// answer does not say whether it exists elsewhere.
func TestAForeignIDAnswersAsAMissingOne(t *testing.T) {
	ctx := context.Background()
	api := newAppRoleAPI(t)

	type ids struct{ workflow, group, job string }
	create := func(label string) (string, ids) {
		projectID := testutil.ID("project-foreign-ids-" + label)
		require.NoError(t, api.admin.CreateProject(ctx, &domain.Project{ID: projectID, OrgID: "org-foreign-ids-" + label, Name: label}))
		job := testutil.MustCreateJob(t, ctx, api.admin, &testutil.JobOpts{ProjectID: &projectID})
		workflow := testutil.MustCreateWorkflow(t, ctx, api.admin, &testutil.WorkflowOpts{ProjectID: &projectID})
		testutil.MustCreateWorkflowStep(t, ctx, api.admin, workflow.ID, &testutil.WorkflowStepOpts{JobID: &job.ID})
		require.NoError(t, api.admin.CreateWorkflowVersionSnapshot(ctx, workflow.ID, workflow.Version))
		scope, err := store.NewProjectScope(projectID)
		require.NoError(t, err)
		group := &domain.JobGroup{ProjectID: projectID, Name: label, Slug: label}
		require.NoError(t, api.admin.CreateJobGroup(ctx, scope, group))
		return projectID, ids{workflow.ID, group.ID, job.ID}
	}
	mine, own := create("mine")
	_, foreign := create("theirs")
	const absent = "0190c7b2-0000-7000-8000-00000000dead"
	missing := ids{absent, absent, absent}

	now := time.Now().UTC()
	span := "?from=" + now.Add(-time.Hour).Format(time.RFC3339) + "&to=" + now.Format(time.RFC3339)
	for name, route := range map[string]struct {
		method  string
		path    func(ids) string
		message string
	}{
		"the plan of a workflow":   {http.MethodPost, func(i ids) string { return "/v1/workflows/" + i.workflow + "/plan" }, "workflow not found"},
		"the jobs of a job group":  {http.MethodGet, func(i ids) string { return "/v1/job-groups/" + i.group + "/jobs" }, "job group not found"},
		"the run history of a job": {http.MethodGet, func(i ids) string { return "/v1/analytics/jobs/" + i.job + "/history" + span }, "job not found"},
	} {
		t.Run("REST-462 "+name, func(t *testing.T) {
			body := ""
			if route.method == http.MethodPost {
				body = `{}`
			}
			answerTo := func(of ids) (int, APIError) {
				rec := api.internal(route.method, route.path(of), mine, body)
				var answer struct{ Error APIError }
				if rec.Code >= http.StatusBadRequest {
					require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &answer), rec.Body.String())
				}
				return rec.Code, answer.Error
			}

			foreignCode, foreignError := answerTo(foreign)
			missingCode, missingError := answerTo(missing)
			ownCode, ownError := answerTo(own)

			assert.Equal(t, http.StatusNotFound, foreignCode)
			assert.Equal(t, APIError{Code: ErrorCodeNotFound, Message: route.message}, foreignError)
			assert.Equal(t, foreignCode, missingCode)
			assert.Equal(t, foreignError, missingError)
			assert.Equal(t, http.StatusOK, ownCode, ownError)
		})
	}

	t.Run("REST-463 events sent by a prefix no wait has answer 200 with none resolved", func(t *testing.T) {
		rec := api.internal(http.MethodPost, "/v1/events/prefix/nobody-waits:/send", mine, `{"payload":{}}`)

		require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
		var answer struct{ Resolved int }
		require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &answer))
		assert.Zero(t, answer.Resolved)
	})
}
