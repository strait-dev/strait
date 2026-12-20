//go:build integration

package rest

import (
	"context"
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/testutil"
)

// A pipeline run pinned to aa whose step job has since moved to bb starts that
// step in bb. The step run is bb's, so aa reads the pipeline run without it.
func TestPinnedPipelineRunHidesStepRunsOfAnotherEnvironment(t *testing.T) {
	ctx := context.Background()
	p := newBoundProject(t, "moved-step")

	job := func(slug string) string {
		return p.send(t, http.MethodPost, "/v2/jobs", p.aa, map[string]any{
			"project_id": p.id, "environment_id": p.aaID, "name": slug, "slug": slug, "endpoint_url": "https://example.com/run",
		}, http.StatusCreated)
	}
	stays, moves := job("stays"), job("moves")
	pipeline := p.send(t, http.MethodPost, "/v2/pipelines", p.aa, map[string]any{
		"project_id": p.id, "name": "pinned", "slug": "pinned",
		"steps": []map[string]any{{"step_ref": "stays", "job_id": stays}, {"step_ref": "moves", "job_id": moves}},
	}, http.StatusCreated)
	p.moveJob(t, moves, p.bbID)

	pipelineRun := func() *domain.PipelineRun {
		run := &domain.PipelineRun{
			PipelineID: pipeline, PipelineVersion: 1, ProjectID: p.id,
			Status: domain.WfStatusRunning, TriggeredBy: domain.TriggerManual,
		}
		require.NoError(t, p.admin.CreatePipelineRun(ctx, run))
		return run
	}
	run, other := pipelineRun(), pipelineRun()

	// step gives the pipeline run a finished step whose job run is the job's.
	step := func(ref, jobID, output string) string {
		var stepID string
		require.NoError(t, p.db.Pool.QueryRow(ctx, `
			SELECT s.step ->> 'id' FROM pipeline_versions v, jsonb_array_elements(v.definition -> 'steps') s(step)
			WHERE v.pipeline_id = $1 AND s.step ->> 'step_ref' = $2`, pipeline, ref).Scan(&stepID))
		stepRun := &domain.PipelineStepRun{
			ID: testutil.ID("moved-step-" + ref), PipelineRunID: run.ID, PipelineStepID: stepID, StepRef: ref, Status: domain.StepPending,
		}
		require.NoError(t, p.admin.CreatePipelineStepRun(ctx, stepRun))
		jobRun := testutil.BuildRun(&domain.Job{ID: jobID, ProjectID: p.id}, &testutil.RunOpts{Status: new(domain.RunStateQueued)})
		jobRun.JobVersion = 1
		jobRun.PipelineStepRunID = stepRun.ID
		require.NoError(t, p.admin.CreateRun(ctx, jobRun))
		_, err := p.db.Pool.Exec(ctx, `UPDATE pipeline_step_runs SET job_run_id = $1, output = $2::jsonb, status = 'completed' WHERE id = $3`,
			jobRun.ID, output, stepRun.ID)
		require.NoError(t, err)
		return jobRun.ID
	}
	aaJobRun := step("stays", stays, `{"of":"output-of-aa"}`)
	bbJobRun := step("moves", moves, `{"of":"output-of-bb"}`)
	require.Equal(t, 1, p.count(t, `SELECT count(*) FROM runs WHERE id = $1 AND environment_id = $2`, bbJobRun, p.bbID))
	require.Equal(t, 1, p.count(t, `SELECT count(*) FROM runs WHERE id = $1 AND environment_id = $2`, run.ID, p.aaID))

	t.Run("PIPE-204 a pinned pipeline run does not show a step run that is in another environment", func(t *testing.T) {
		base := "/v2/runs/" + run.ID
		for _, path := range []string{"/steps", "/debug-view", "/timeline", "/graph", "/compare?with_run_id=" + other.ID} {
			rec := p.bearer(http.MethodGet, base+path, p.aa, "")
			require.Equal(t, http.StatusOK, rec.Code, "GET %s: %s", path, rec.Body.String())
			assert.NotContains(t, rec.Body.String(), "output-of-bb", path)
			assert.NotContains(t, rec.Body.String(), bbJobRun, path)
		}
		steps := p.bearer(http.MethodGet, base+"/steps", p.aa, "")
		assert.Contains(t, steps.Body.String(), aaJobRun)
		assert.Contains(t, steps.Body.String(), "output-of-aa")
		p.send(t, http.MethodGet, "/v2/runs/"+bbJobRun, p.aa, nil, http.StatusNotFound)

		all := p.bearer(http.MethodGet, base+"/steps", p.project, "")
		require.Equal(t, http.StatusOK, all.Code, all.Body.String())
		assert.Contains(t, all.Body.String(), "output-of-aa")
		assert.Contains(t, all.Body.String(), "output-of-bb")

		// Retention deletes job runs and leaves the step runs. The step is then
		// judged by where its job is now.
		_, err := p.db.Pool.Exec(ctx, `DELETE FROM runs WHERE id = ANY($1::uuid[])`, []string{aaJobRun, bbJobRun})
		require.NoError(t, err)
		kept := p.bearer(http.MethodGet, base+"/steps", p.aa, "")
		require.Equal(t, http.StatusOK, kept.Code, kept.Body.String())
		assert.Contains(t, kept.Body.String(), "output-of-aa")
		assert.NotContains(t, kept.Body.String(), "output-of-bb")
	})

	t.Run("PIPE-205 an action on a pinned run whose step job moved is refused with 403", func(t *testing.T) {
		actions := []struct {
			path string
			body any
		}{
			{path: "/cancel"},
			{path: "/pause"},
			{path: "/resume"},
			{path: "/replay", body: map[string]any{"from": "unfinished"}},
		}
		for _, a := range actions {
			p.send(t, http.MethodPost, "/v2/runs/"+other.ID+a.path, p.aa, a.body, http.StatusForbidden)
			p.send(t, http.MethodPost, "/v2/runs/"+other.ID+a.path, p.bb, a.body, http.StatusNotFound)
		}
		assert.Equal(t, 1, p.count(t, `SELECT count(*) FROM runs WHERE id = $1 AND state = 'running'`, other.ID))
		p.send(t, http.MethodPost, "/v2/runs/"+other.ID+"/cancel", p.project, nil, http.StatusOK)
	})
}
