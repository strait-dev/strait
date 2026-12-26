//go:build integration

package rest

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/testutil"
	"strait/internal/testutil/tasks"
)

// TestMaxJobsStopsEveryWayToCreateAJob pins the max_jobs setting of a project: no
// create passes it, alone or with others at once, and nothing else asks for it.
func TestMaxJobsStopsEveryWayToCreateAJob(t *testing.T) {
	ctx := context.Background()
	api := newAppRoleAPI(t)

	// project has limit as its max_jobs and holds that many jobs already, less free.
	project := func(t *testing.T, limit, free int) (projectID, jobID string) {
		t.Helper()
		projectID = testutil.ID("max-jobs-" + t.Name())
		require.NoError(t, api.admin.CreateProject(ctx, &domain.Project{ID: projectID, OrgID: "org-max-jobs", Name: t.Name()}))
		for range limit - free {
			jobID = testutil.MustCreateJob(t, ctx, api.admin, &testutil.JobOpts{ProjectID: &projectID}).ID
		}
		_, err := api.db.Pool.Exec(ctx, `
			INSERT INTO project_settings (project_id, max_jobs) VALUES ($1, $2)
			ON CONFLICT (project_id) DO UPDATE SET max_jobs = EXCLUDED.max_jobs`, projectID, limit)
		require.NoError(t, err)
		return projectID, jobID
	}
	jobsOf := func(t *testing.T, projectID string) int {
		t.Helper()
		return api.count(t, `SELECT count(*) FROM jobs WHERE project_id = $1`, projectID)
	}
	refused := func(t *testing.T, rec *httptest.ResponseRecorder, limit int64) {
		t.Helper()
		require.Equal(t, http.StatusTooManyRequests, rec.Code, rec.Body.String())
		var answer struct {
			Error APIError `json:"error"`
		}
		require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &answer))
		assert.Equal(t, APIError{
			Code: ErrorCodeLimitExceeded, Message: "project limit reached: jobs", Kind: "jobs", Limit: &limit, Current: &limit,
		}, answer.Error)
	}

	t.Run("USE-160 a create at the limit is refused and stores nothing", func(t *testing.T) {
		projectID, _ := project(t, 2, 1)

		first := api.internal(http.MethodPost, "/v2/jobs", projectID, batchJobItem(projectID, "first"))
		second := api.internal(http.MethodPost, "/v2/jobs", projectID, batchJobItem(projectID, "second"))

		assert.Equal(t, http.StatusCreated, first.Code, first.Body.String())
		refused(t, second, 2)
		assert.Equal(t, 2, jobsOf(t, projectID))
	})

	t.Run("USE-160 a clone at the limit is refused and stores nothing", func(t *testing.T) {
		projectID, jobID := project(t, 2, 0)

		rec := api.internal(http.MethodPost, "/v2/jobs/"+jobID+"/clone", projectID, `{"name":"copy","slug":"copy"}`)

		refused(t, rec, 2)
		assert.Equal(t, 2, jobsOf(t, projectID))
	})

	t.Run("USE-160 a batch creates up to the limit and refuses the rest", func(t *testing.T) {
		projectID, _ := project(t, 3, 2)
		items := []string{batchJobItem(projectID, "a"), batchJobItem(projectID, "b"), batchJobItem(projectID, "c")}

		rec := api.internal(http.MethodPost, "/v2/jobs/bulk-create", projectID, `{"jobs":[`+strings.Join(items, ",")+`]}`)

		require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
		answer := decodeBatch(t, rec)
		assert.Len(t, answer.Created, 2)
		assert.Equal(t, []jobBatchFailure{{Index: 2, Message: "project limit reached: jobs"}}, answer.Errors)
		assert.Equal(t, 3, jobsOf(t, projectID))
	})

	// Creates at once, each way and with and without a project on the request,
	// since a request that names none runs in no transaction of its own.
	t.Run("USE-161 creates at once never pass the limit together", func(t *testing.T) {
		const limit, free = 8, 4
		projectID, jobID := project(t, limit, free)
		const each = 6
		answers := make(chan *httptest.ResponseRecorder, 4*each)
		wg := tasks.New(t)
		for i := range each {
			send := func(path, acting, body string) {
				wg.Go(func() { answers <- api.internal(http.MethodPost, path, acting, body) })
			}
			send("/v2/jobs", projectID, batchJobItem(projectID, fmt.Sprintf("create-%d", i)))
			send("/v2/jobs", "", batchJobItem(projectID, fmt.Sprintf("create-alone-%d", i)))
			send("/v2/jobs/"+jobID+"/clone", projectID, fmt.Sprintf(`{"name":"clone","slug":"clone-%d"}`, i))
			send("/v2/jobs/bulk-create", projectID, `{"jobs":[`+batchJobItem(projectID, fmt.Sprintf("batch-%d", i))+`]}`)
		}
		wg.Wait()
		close(answers)

		created := 0
		for rec := range answers {
			switch rec.Code {
			case http.StatusCreated:
				created++
			case http.StatusOK:
				created += len(decodeBatch(t, rec).Created)
			default:
				assert.Contains(t, []int{http.StatusTooManyRequests, http.StatusBadRequest}, rec.Code, rec.Body.String())
			}
		}
		assert.Equal(t, free, created)
		assert.Equal(t, limit, jobsOf(t, projectID))
	})

	t.Run("USE-162 a project over a limit set later keeps and changes its jobs", func(t *testing.T) {
		projectID, jobID := project(t, 3, 0)
		_, err := api.db.Pool.Exec(ctx, `UPDATE project_settings SET max_jobs = 1 WHERE project_id = $1`, projectID)
		require.NoError(t, err)

		changed := api.internal(http.MethodPatch, "/v2/jobs/"+jobID, projectID, `{"name":"renamed","timeout_secs":77}`)
		versions := api.count(t, `SELECT count(*) FROM job_versions WHERE job_id = $1`, jobID)
		create := api.internal(http.MethodPost, "/v2/jobs", projectID, batchJobItem(projectID, "one-more"))

		assert.Equal(t, http.StatusOK, changed.Code, changed.Body.String())
		assert.Equal(t, 2, versions)
		assert.Equal(t, http.StatusTooManyRequests, create.Code, create.Body.String())
		assert.Equal(t, 3, jobsOf(t, projectID))
	})

	t.Run("USE-162 a deleted job makes room for another", func(t *testing.T) {
		projectID, jobID := project(t, 1, 0)

		deleted := api.internal(http.MethodDelete, "/v2/jobs/"+jobID, projectID, "")
		create := api.internal(http.MethodPost, "/v2/jobs", projectID, batchJobItem(projectID, "in-its-place"))

		require.Less(t, deleted.Code, http.StatusBadRequest, deleted.Body.String())
		assert.Equal(t, http.StatusCreated, create.Code, create.Body.String())
	})
}
