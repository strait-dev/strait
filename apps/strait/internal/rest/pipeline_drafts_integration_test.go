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
	"strait/internal/publicid/publicidtest"
	"strait/internal/testutil"
	"strait/internal/testutil/tasks"
)

// defineAPI defines pipelines of one project through the API.
type defineAPI struct {
	appRoleAPI
	project, job string
}

func newDefineAPI(t *testing.T) defineAPI {
	t.Helper()
	ctx := context.Background()
	api := defineAPI{appRoleAPI: newReplayAPI(t), project: testutil.ID("define-" + domain.NewIDString())}
	require.NoError(t, api.admin.CreateProject(ctx, &domain.Project{ID: api.project, OrgID: "org-define", Name: "define"}))
	api.job = testutil.MustCreateJob(t, ctx, api.admin, &testutil.JobOpts{ProjectID: &api.project}).ID
	return api
}

func (a defineAPI) call(method, path, body string) *httptest.ResponseRecorder {
	req := httptest.NewRequestWithContext(context.Background(), method, path, strings.NewReader(body))
	req.Header.Set("X-Internal-Secret", "test-secret-value")
	req.Header.Set("X-Project-Id", a.project)
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	publicidtest.Customer(a.srv).ServeHTTP(rec, req)
	return rec
}

func (a defineAPI) jobStep(ref string) string {
	return fmt.Sprintf(`{"step_ref":%q,"job_id":%q}`, ref, a.job)
}

func subStep(pipelineID string) string {
	return fmt.Sprintf(`{"step_ref":"sub","step_type":"sub_pipeline","sub_pipeline_id":%q}`, pipelineID)
}

func (a defineAPI) create(t *testing.T, slug, step string) string {
	t.Helper()
	rec := a.call(http.MethodPost, "/v2/pipelines", fmt.Sprintf(`{"project_id":%q,"name":%q,"slug":%q,"steps":[%s]}`, a.project, slug, slug, step))
	require.Equal(t, http.StatusCreated, rec.Code, rec.Body.String())
	var created struct {
		ID string `json:"id"`
	}
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &created))
	require.NotEmpty(t, created.ID, rec.Body.String())
	return created.ID
}

func (a defineAPI) versions(t *testing.T, pipelineID string) int {
	t.Helper()
	var n int
	require.NoError(t, a.db.Pool.QueryRow(context.Background(),
		`SELECT count(*) FROM pipeline_versions WHERE pipeline_id = $1`, pipelineID).Scan(&n))
	return n
}

func TestPIPE029_DraftBecomesAVersionOnPublish(t *testing.T) {
	api := newDefineAPI(t)
	id := api.create(t, "draft", api.jobStep("a"))
	draft := "/v2/pipelines/" + id + "/draft"
	save := func(t *testing.T, body string) {
		t.Helper()
		rec := api.call(http.MethodPut, draft, body)
		require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	}

	t.Run("PIPE-029 an edit of the draft makes no version until it is published", func(t *testing.T) {
		save(t, `{"definition":{"steps":[`+api.jobStep("a")+`,`+api.jobStep("b")+`]}}`)
		save(t, `{"definition":{"steps":[`+api.jobStep("a")+`,`+api.jobStep("c")+`]}}`)
		assert.Equal(t, 1, api.versions(t, id))

		rec := api.call(http.MethodPost, draft+"/publish", "")
		require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
		assert.Equal(t, 2, api.versions(t, id))
		steps, err := api.admin.ListStepsByPipelineVersion(context.Background(), id, 2)
		require.NoError(t, err)
		require.Len(t, steps, 2)
		assert.Equal(t, "c", steps[1].StepRef)
		assert.Equal(t, http.StatusNotFound, api.call(http.MethodGet, draft, "").Code, "a published draft is gone")
	})

	t.Run("PIPE-029 a draft may be invalid, and validate and publish say why", func(t *testing.T) {
		save(t, `{"definition":{"steps":[{"step_ref":"a","job_id":"`+api.job+`","depends_on":["gone"]},`+api.jobStep("c")+`]}}`)
		rec := api.call(http.MethodPost, draft+"/validate", "")
		require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
		assert.Contains(t, rec.Body.String(), `"valid":false`)
		assert.Contains(t, rec.Body.String(), "gone")
		rec = api.call(http.MethodPost, draft+"/publish", "")
		assert.Equal(t, http.StatusBadRequest, rec.Code, rec.Body.String())
		assert.Equal(t, 2, api.versions(t, id))
	})

	t.Run("PIPE-029 a draft whose base was replaced is not published", func(t *testing.T) {
		save(t, `{"definition":{"description":"from the draft"}}`)
		rec := api.call(http.MethodPatch, "/v2/pipelines/"+id, `{"description":"from an update"}`)
		require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
		rec = api.call(http.MethodPost, draft+"/publish", "")
		assert.Equal(t, http.StatusConflict, rec.Code, rec.Body.String())
		assert.Equal(t, 3, api.versions(t, id))
		assert.Equal(t, http.StatusNoContent, api.call(http.MethodDelete, draft, "").Code)
	})

	t.Run("PIPE-029 of several publishes at once one makes the version", func(t *testing.T) {
		save(t, `{"definition":{"description":"published once"}}`)
		const callers = 6
		codes := make([]int, callers)
		group := tasks.New(t)
		for i := range callers {
			group.Go(func() { codes[i] = api.call(http.MethodPost, draft+"/publish", "").Code })
		}
		group.Wait()
		won := 0
		for _, code := range codes {
			if code == http.StatusOK {
				won++
				continue
			}
			assert.Contains(t, []int{http.StatusNotFound, http.StatusConflict}, code)
		}
		assert.Equal(t, 1, won, codes)
		assert.Equal(t, 4, api.versions(t, id))
	})
}

func TestRUNS238_LoopIsRefusedWhenDefined(t *testing.T) {
	ctx := context.Background()
	api := newDefineAPI(t)
	setSteps := func(id, step string) *httptest.ResponseRecorder {
		return api.call(http.MethodPatch, "/v2/pipelines/"+id, `{"steps":[`+step+`]}`)
	}
	refused := func(t *testing.T, rec *httptest.ResponseRecorder) {
		t.Helper()
		assert.Equal(t, http.StatusBadRequest, rec.Code, rec.Body.String())
		assert.Contains(t, rec.Body.String(), "would start itself again")
	}

	t.Run("RUNS-238 a pipeline that starts itself is refused", func(t *testing.T) {
		id := api.create(t, "self", api.jobStep("sub"))
		rec := setSteps(id, subStep(id))
		assert.Equal(t, http.StatusBadRequest, rec.Code, rec.Body.String())
		assert.Equal(t, 1, api.versions(t, id))
	})

	t.Run("RUNS-238 a loop over several pipelines is refused", func(t *testing.T) {
		c := api.create(t, "c", api.jobStep("sub"))
		b := api.create(t, "b", subStep(c))
		a := api.create(t, "a", subStep(b))
		refused(t, setSteps(c, subStep(a)))

		rec := api.call(http.MethodPut, "/v2/pipelines/"+c+"/draft", `{"definition":{"steps":[`+subStep(a)+`]}}`)
		require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
		refused(t, api.call(http.MethodPost, "/v2/pipelines/"+c+"/draft/publish", ""))
		assert.Equal(t, 1, api.versions(t, c))
	})

	t.Run("RUNS-238 a loop through a version that only a canary starts is refused", func(t *testing.T) {
		b := api.create(t, "canary-b", api.jobStep("sub"))
		a := api.create(t, "canary-a", subStep(b))
		rec := setSteps(a, api.jobStep("sub"))
		require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
		_, err := api.db.Pool.Exec(ctx, `INSERT INTO canary_deployments (id, pipeline_id, project_id, source_version, target_version, traffic_pct, status)
			VALUES (uuidv7(), $1, $2, 1, 2, 50, 'active')`, a, api.project)
		require.NoError(t, err)
		refused(t, setSteps(b, subStep(a)))
	})

	t.Run("RUNS-238 two edits at once cannot close a loop together", func(t *testing.T) {
		for round := range 8 {
			x := api.create(t, fmt.Sprintf("x%d", round), api.jobStep("sub"))
			y := api.create(t, fmt.Sprintf("y%d", round), api.jobStep("sub"))
			var first, second *httptest.ResponseRecorder
			group := tasks.New(t)
			group.Go(func() { first = setSteps(x, subStep(y)) })
			group.Go(func() { second = setSteps(y, subStep(x)) })
			group.Wait()
			assert.ElementsMatch(t, []int{http.StatusOK, http.StatusBadRequest}, []int{first.Code, second.Code},
				"%s %s", first.Body, second.Body)
		}
	})

	t.Run("RUNS-238 a job that a version still runs cannot be deleted", func(t *testing.T) {
		rec := api.call(http.MethodDelete, "/v2/jobs/"+api.job, "")
		assert.Equal(t, http.StatusConflict, rec.Code, rec.Body.String())
	})
}
