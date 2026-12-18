//go:build integration

package api

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/testutil"
)

// A bulk trigger is all or nothing: every item becomes a run, or the answer names the first item that was
// refused and nothing is stored.
func TestBulkTriggerBoundaries(t *testing.T) {
	ctx := context.Background()
	api := newDispatchAPI(t)
	const limit = 500
	api.srv.config.MaxBulkTriggerItems = limit
	projectID := testutil.ID("bulk-boundaries")
	require.NoError(t, api.admin.CreateProject(ctx, &domain.Project{ID: projectID, OrgID: "org-bulk-boundaries", Name: "bulk"}))
	job := testutil.MustCreateJob(t, ctx, api.admin, &testutil.JobOpts{ProjectID: &projectID})

	stored := func(t *testing.T) (runs, batches int) {
		t.Helper()
		return api.count(t, `SELECT count(*) FROM runs WHERE project_id = $1`, projectID),
			api.count(t, `SELECT count(*) FROM batch_operations WHERE project_id = $1`, projectID)
	}
	send := func(items ...string) *httptest.ResponseRecorder {
		return api.internal(http.MethodPost, "/v1/jobs/"+job.ID+"/trigger/bulk", projectID, `{"items":[`+strings.Join(items, ",")+`]}`)
	}
	many := func(n int) []string {
		items := make([]string, n)
		for i := range items {
			items[i] = fmt.Sprintf(`{"payload":{"n":%d}}`, i)
		}
		return items
	}

	for _, n := range []int{1, limit} {
		t.Run(fmt.Sprintf("REST-076 RUNS-240 %d items are %d runs", n, n), func(t *testing.T) {
			before, _ := stored(t)
			rec := send(many(n)...)
			require.Equal(t, http.StatusCreated, rec.Code, rec.Body.String())
			var answer BulkTriggerResponse
			require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &answer))
			assert.Equal(t, n, answer.Created)
			assert.Len(t, answer.Results, n)
			after, _ := stored(t)
			assert.Equal(t, before+n, after)
			assert.Equal(t, 1, api.count(t, `SELECT count(*) FROM batch_operations
				WHERE id = $1 AND item_count = $2 AND created_count = $2`, answer.BatchID, n))
		})
	}

	tooLarge := `{"payload":{"data":"` + strings.Repeat("a", maxPayloadSize) + `"}}`
	for _, tc := range []struct {
		name  string
		items []string
		body  int64
		code  int
		says  string
	}{
		{"REST-077 RUNS-240 no items", nil, 0, http.StatusUnprocessableEntity, "items"},
		{"REST-077 RUNS-240 one item over the limit", many(limit + 1), 0, http.StatusBadRequest, "maximum 500 items"},
		{"REST-078 an invalid item between valid ones", []string{`{"payload":{}}`, `{"payload":{},"ttl_secs":-1}`, `{"payload":{}}`}, 0, http.StatusUnprocessableEntity, "item 1"},
		{"REST-079 an item over the payload limit", []string{`{"payload":{}}`, tooLarge}, 2 * maxPayloadSize, http.StatusBadRequest, "item 1"},
		{"REST-079 an item over the request limit", []string{`{"payload":{}}`, tooLarge}, 0, http.StatusRequestEntityTooLarge, ""},
		{"REST-080 every item invalid", []string{`{"payload":{},"ttl_secs":-1}`, `{"payload":{},"ttl_secs":-1}`}, 0, http.StatusUnprocessableEntity, "item 0"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.body > 0 {
				limit := api.srv.maxRequestBodySize
				api.srv.maxRequestBodySize = tc.body
				defer func() { api.srv.maxRequestBodySize = limit }()
			}
			runs, batches := stored(t)
			rec := send(tc.items...)
			assert.Equal(t, tc.code, rec.Code, rec.Body.String())
			assert.Contains(t, rec.Body.String(), tc.says)
			afterRuns, afterBatches := stored(t)
			assert.Equal(t, []int{runs, batches}, []int{afterRuns, afterBatches}, "a refused request stores nothing")
		})
	}
}

// The start time of a trigger, through the route.
func TestTriggerScheduledAtBoundaries_RUNS053(t *testing.T) {
	ctx := context.Background()
	api := newDispatchAPI(t)
	projectID := testutil.ID("scheduled-at")
	require.NoError(t, api.admin.CreateProject(ctx, &domain.Project{ID: projectID, OrgID: "org-scheduled-at", Name: "scheduled"}))
	job := testutil.MustCreateJob(t, ctx, api.admin, &testutil.JobOpts{ProjectID: &projectID})

	const month = 30 * 24 * time.Hour
	for _, tc := range []struct {
		name  string
		after time.Duration
		code  int
		state string
	}{
		{"a second ago", -time.Second, http.StatusBadRequest, ""},
		{"30 days", month, http.StatusCreated, string(domain.RunStateScheduled)},
		{"30 days and a minute", month + time.Minute, http.StatusBadRequest, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			before := api.count(t, `SELECT count(*) FROM runs WHERE project_id = $1`, projectID)
			rec := api.internal(http.MethodPost, "/v1/jobs/"+job.ID+"/trigger", projectID,
				fmt.Sprintf(`{"payload":{},"scheduled_at":%q}`, time.Now().Add(tc.after).UTC().Format(time.RFC3339Nano)))
			require.Equal(t, tc.code, rec.Code, rec.Body.String())
			after := api.count(t, `SELECT count(*) FROM runs WHERE project_id = $1`, projectID)
			if tc.state == "" {
				assert.Equal(t, before, after)
				return
			}
			assert.Equal(t, before+1, after)
			assert.Equal(t, tc.state, jsonField(t, rec.Body.String(), "status"))
		})
	}
}

// An override may turn a step on or off and nothing else: what else it carries does not reach the run.
func TestPipelineTrigger_StepOverrideChangesNothingElse_PIPE064(t *testing.T) {
	ctx := context.Background()
	api := newDispatchAPI(t)
	projectID, pipelineID := api.toolsPipeline(t, "override-fields")
	other := testutil.MustCreateJob(t, ctx, api.admin, &testutil.JobOpts{ProjectID: &projectID})

	rec := api.internal(http.MethodPost, "/v1/pipelines/"+pipelineID+"/trigger", projectID, `{"step_overrides":[{
		"step_ref":"charge","enabled":true,"job_id":"`+other.ID+`","payload":{"amount":1},"depends_on":["ship"],
		"timeout_secs":1,"on_failure":"continue","project_id":"another"}]}`)
	require.Equal(t, http.StatusCreated, rec.Code, rec.Body.String())
	runID := jsonField(t, rec.Body.String(), "id")
	require.NotEmpty(t, runID)
	assert.Equal(t, 1, api.count(t, `SELECT count(*) FROM runs WHERE id = $1 AND project_id = $2`, runID, projectID))
	assert.Zero(t, api.count(t, `SELECT count(*) FROM runs WHERE definition_id = $1`, other.ID), "the override started another job")
	assert.Equal(t, 1, api.count(t, `SELECT count(*) FROM runs WHERE project_id = $1 AND kind = 'job'`, projectID), "only the first step starts")
	assert.Zero(t, api.count(t, `SELECT count(*) FROM runs WHERE project_id = $1 AND kind = 'job' AND payload::text LIKE '%amount%'`, projectID))
}
