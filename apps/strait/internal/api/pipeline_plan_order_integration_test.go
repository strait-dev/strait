//go:build integration

package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/testutil"
)

// TestIntegration_PlanOrderIsTheEngineStartOrder_PIPE209 pins that the plan route lists the steps
// in the order the engine starts them when a run allows one step at a time.
func TestIntegration_PlanOrderIsTheEngineStartOrder_PIPE209(t *testing.T) {
	step := func(ref string, dependsOn ...string) domain.PipelineStep {
		return domain.PipelineStep{StepRef: ref, DependsOn: dependsOn}
	}
	// A trigger starts the first root of the definition, so each graph lists its smallest root first.
	for name, graph := range map[string][]domain.PipelineStep{
		"chain":                     {step("a"), step("b", "a"), step("c", "b")},
		"two roots":                 {step("a"), step("c"), step("d", "a"), step("b", "c")},
		"diamond listed backwards":  {step("d", "b", "c"), step("c", "a"), step("b", "a"), step("a")},
		"small ref deep in a chain": {step("m"), step("z", "m"), step("a", "z"), step("n", "m")},
		"fan out from two roots":    {step("a"), step("e"), step("b", "e"), step("d", "a"), step("c", "d")},
	} {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			f := newPipelineRouteFixture(t)
			wf := testutil.MustCreatePipeline(t, ctx, f.q, &testutil.PipelineOpts{ProjectID: &f.project})
			_, err := f.db.Pool.Exec(ctx, `UPDATE pipelines SET max_parallel_steps = 1 WHERE id = $1`, wf.ID)
			require.NoError(t, err)
			for _, s := range graph {
				s.PipelineID, s.StepType, s.JobID = wf.ID, domain.PipelineStepTypeJob, f.job.ID
				require.NoError(t, f.q.CreatePipelineStep(ctx, &s))
			}
			require.NoError(t, f.q.CreatePipelineVersionSnapshot(ctx, wf.ID, wf.Version))

			w := httptest.NewRecorder()
			f.srv.ServeHTTP(w, authedProjectRequest(http.MethodPost, "/v1/pipelines/"+wf.ID+"/plan", `{}`, f.project))
			require.Equal(t, http.StatusOK, w.Code, w.Body.String())
			var plan struct {
				Order []string `json:"topological_order"`
			}
			require.NoError(t, json.Unmarshal(w.Body.Bytes(), &plan))

			run, err := f.srv.pipelineEngine.TriggerPipeline(ctx, wf.ID, f.project, nil, domain.TriggerManual, nil, nil)
			require.NoError(t, err)
			var started []string
			for range graph {
				statuses, err := f.q.ListStepRunStatusesByPipelineRun(ctx, run.ID)
				require.NoError(t, err)
				var running []string
				for ref, status := range statuses {
					if status == domain.StepRunning {
						running = append(running, ref)
					}
				}
				require.Len(t, running, 1, "one step at a time, after %v", started)
				started = append(started, running[0])
				stepRun, err := f.q.GetStepRunByPipelineRunAndRef(ctx, run.ID, running[0])
				require.NoError(t, err)
				require.NoError(t, f.callback.OnJobRunTerminal(ctx, &domain.JobRun{
					ID: stepRun.JobRunID, JobID: f.job.ID, ProjectID: f.project, PipelineStepRunID: stepRun.ID, Status: domain.RunStateCompleted,
				}))
			}
			assert.Equal(t, started, plan.Order)
		})
	}
}
