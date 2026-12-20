//go:build integration

package rest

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
	api.srv.analyticsStore = &AnalyticsStoreMock{
		GetJobHistoryFunc: func(context.Context, string, string, time.Time, time.Time, string) ([]store.JobHistoryBucket, error) {
			return []store.JobHistoryBucket{}, nil
		},
	}

	type ids struct{ pipeline, group, job string }
	create := func(label string) (string, ids) {
		projectID := testutil.ID("project-foreign-ids-" + label)
		require.NoError(t, api.admin.CreateProject(ctx, &domain.Project{ID: projectID, OrgID: "org-foreign-ids-" + label, Name: label}))
		job := testutil.MustCreateJob(t, ctx, api.admin, &testutil.JobOpts{ProjectID: &projectID})
		pipeline := testutil.MustCreatePipeline(t, ctx, api.admin, &testutil.PipelineOpts{ProjectID: &projectID})
		testutil.MustCreatePipelineStep(t, ctx, api.admin, pipeline.ID, &testutil.PipelineStepOpts{JobID: &job.ID})
		scope, err := store.NewProjectScope(projectID)
		require.NoError(t, err)
		group := &domain.JobGroup{ProjectID: projectID, Name: label, Slug: label}
		require.NoError(t, api.admin.CreateJobGroup(ctx, scope, group))
		return projectID, ids{pipeline.ID, group.ID, job.ID}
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
		"the plan of a pipeline":   {http.MethodPost, func(i ids) string { return "/v2/pipelines/" + i.pipeline + "/plan" }, "pipeline not found"},
		"the jobs of a job group":  {http.MethodGet, func(i ids) string { return "/v2/jobs?job_group_id=" + i.group }, "job group not found"},
		"the run history of a job": {http.MethodGet, func(i ids) string { return "/v2/analytics/job-history" + span + "&job_id=" + i.job }, "job not found"},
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

	t.Run("REST-463 events sent by a prefix no wait has answer 201 with none sent", func(t *testing.T) {
		rec := api.internal(http.MethodPost, "/v2/events", mine, `{"key_prefix":"nobody-waits:","payload":{}}`)

		require.Equal(t, http.StatusCreated, rec.Code, rec.Body.String())
		var answer struct{ Sent int }
		require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &answer))
		assert.Zero(t, answer.Sent)
	})
}
