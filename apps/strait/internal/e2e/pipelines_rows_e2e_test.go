//go:build integration

package e2e_test

import (
	"context"
	"log/slog"
	"net/http"
	"sync"
	"testing"
	"time"

	"strait/internal/api"
	"strait/internal/config"
	"strait/internal/domain"
	"strait/internal/scheduler"
	"strait/internal/workflow"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// pipelineRig is a real engine, step callback, progression processor, and API
// server over the shared Postgres. It stands in for the worker that finishes
// job runs and for the process that advances steps.
type pipelineRig struct {
	srv  *api.Server
	cb   *workflow.StepCallback
	proc *workflow.ProgressionProcessor
}

func newPipelineRig(t *testing.T) *pipelineRig {
	t.Helper()
	engine := workflow.NewWorkflowEngine(testStore, testQueue, slog.Default())
	cb := workflow.NewStepCallback(testStore, engine, slog.Default())
	return &pipelineRig{
		srv:  pipelineServer(t, engine, cb),
		cb:   cb,
		proc: workflow.NewProgressionProcessor(testStore, cb, workflow.ProgressionProcessorConfig{Limit: 100}),
	}
}

// pipelineServer is the workflow API server wired as production wires it, with
// a transaction pool so a multi-statement handler commits as one unit.
func pipelineServer(t *testing.T, engine *workflow.WorkflowEngine, cb *workflow.StepCallback) *api.Server {
	t.Helper()
	return api.NewServer(api.ServerDeps{
		Config: &config.Config{
			InternalSecret:           "test-secret-value",
			JWTSigningKey:            testJWTSigningKey,
			RateLimitRequests:        5000,
			RateLimitWindow:          time.Minute,
			TriggerRateLimitRequests: 5000,
			TriggerRateLimitWindow:   time.Minute,
			CORSAllowedOrigins:       []string{"*"},
			MaxBulkTriggerItems:      500,
		},
		Store:            testStore,
		Queue:            testQueue,
		WorkflowEngine:   engine,
		WorkflowCallback: cb,
		TxPool:           testEnv.DB.Pool,
	})
}

// finishJobStep moves the step's job run to completed and hands it to the
// callback, as the worker does when the endpoint replies.
func (r *pipelineRig) finishJobStep(t *testing.T, runID, stepRef string, status domain.RunStatus) {
	t.Helper()
	ctx := context.Background()
	sr := stepRunByRef(t, runID, stepRef)
	require.NotEmpty(t, sr.JobRunID, "step %s has no job run", stepRef)
	require.NoError(t, testStore.UpdateRunStatus(ctx, sr.JobRunID, domain.StatusQueued, domain.StatusDequeued, map[string]any{"started_at": time.Now().UTC()}))
	require.NoError(t, testStore.UpdateRunStatus(ctx, sr.JobRunID, domain.StatusDequeued, domain.StatusExecuting, map[string]any{"started_at": time.Now().UTC()}))
	fields := map[string]any{"finished_at": time.Now().UTC()}
	if status == domain.StatusCompleted {
		fields["result"] = []byte(`{"ok":true}`)
	} else {
		fields["error"] = "forced failure"
	}
	require.NoError(t, testStore.UpdateRunStatus(ctx, sr.JobRunID, domain.StatusExecuting, status, fields))
	jobRun, err := testStore.GetRun(ctx, sr.JobRunID)
	require.NoError(t, err)
	require.NoError(t, r.cb.OnJobRunTerminal(ctx, jobRun))
}

func (r *pipelineRig) advance(t *testing.T) {
	t.Helper()
	for range 5 {
		require.NoError(t, r.proc.ProcessOnce(context.Background()))
	}
}

func stepRunByRef(t *testing.T, runID, stepRef string) domain.WorkflowStepRun {
	t.Helper()
	srs, err := testStore.ListStepRunsByWorkflowRun(context.Background(), runID, 10000, nil)
	require.NoError(t, err)
	return findStepRunByRef(t, srs, stepRef)
}

func jobRunCount(t *testing.T, stepRunID string) int {
	t.Helper()
	var n int
	require.NoError(t, testEnv.DB.Pool.QueryRow(context.Background(),
		`SELECT COUNT(*) FROM job_runs WHERE workflow_step_run_id = $1`, stepRunID).Scan(&n))
	return n
}

func (r *pipelineRig) reaper() *scheduler.Reaper {
	return scheduler.NewReaper(testStore, time.Second, 5*time.Minute, 0, 0, false, r.cb)
}

func TestPipelineRowsE2E(t *testing.T) {
	t.Run("PIPE-089 two parents that finish at the same moment start their dependent once", func(t *testing.T) {
		mustCleanWf(t)
		rig := newPipelineRig(t)
		projectID := "proj-p89-" + newID()
		jobA := wfCreateJob(t, rig.srv, projectID, "A", "p89-a-"+newID())
		jobB := wfCreateJob(t, rig.srv, projectID, "B", "p89-b-"+newID())
		jobC := wfCreateJob(t, rig.srv, projectID, "C", "p89-c-"+newID())

		const pipelines = 12
		runIDs := make([]string, 0, pipelines)
		for i := range pipelines {
			wf := wfCreateWorkflow(t, rig.srv, projectID, "Fan-in", "p89-wf-"+newID(), []map[string]any{
				{"step_ref": "A", "job_id": asString(t, jobA, "id")},
				{"step_ref": "B", "job_id": asString(t, jobB, "id")},
				{"step_ref": "C", "job_id": asString(t, jobC, "id"), "depends_on": []string{"A", "B"}},
			})
			run := wfTriggerWorkflow(t, rig.srv, asString(t, wf, "id"), projectID, map[string]any{"i": i}, nil)
			runIDs = append(runIDs, asString(t, run, "id"))
		}

		var wg sync.WaitGroup
		for _, id := range runIDs {
			for _, ref := range []string{"A", "B"} {
				wg.Add(1)
				go func() {
					defer wg.Done()
					rig.finishJobStep(t, id, ref, domain.StatusCompleted)
				}()
			}
		}
		wg.Wait()
		// Two processors race to advance, as two engine processes do.
		var pwg sync.WaitGroup
		for range 2 {
			pwg.Add(1)
			go func() {
				defer pwg.Done()
				for range 5 {
					_ = rig.proc.ProcessOnce(context.Background())
				}
			}()
		}
		pwg.Wait()

		for _, id := range runIDs {
			c := stepRunByRef(t, id, "C")
			assert.Equal(t, domain.StepRunning, c.Status, "run %s: dependent started", id)
			assert.Equal(t, 1, jobRunCount(t, c.ID), "run %s: exactly one job run for the dependent", id)
		}
	})

	t.Run("PIPE-107 a wait that times out fails its step and the failure policy applies", func(t *testing.T) {
		mustCleanWf(t)
		rig := newPipelineRig(t)
		projectID := "proj-p107-" + newID()
		job := wfCreateJob(t, rig.srv, projectID, "After", "p107-job-"+newID())
		wf := wfCreateWorkflow(t, rig.srv, projectID, "Wait timeout", "p107-wf-"+newID(), []map[string]any{
			{"step_ref": "W", "step_type": "wait_for_event", "event_key": "p107:" + newID(), "event_timeout_secs": 60},
			{"step_ref": "D", "job_id": asString(t, job, "id"), "depends_on": []string{"W"}},
		})
		run := wfTriggerWorkflow(t, rig.srv, asString(t, wf, "id"), projectID, nil, nil)
		runID := asString(t, run, "id")
		w := stepRunByRef(t, runID, "W")
		require.Equal(t, domain.StepWaiting, w.Status)
		_, err := testEnv.DB.Pool.Exec(context.Background(),
			`UPDATE event_triggers SET expires_at = NOW() - interval '1 minute' WHERE workflow_step_run_id = $1`, w.ID)
		require.NoError(t, err)

		rig.reaper().ReapOnce(context.Background())

		trigger, err := testStore.GetEventTriggerByStepRunID(context.Background(), w.ID)
		require.NoError(t, err)
		require.NotNil(t, trigger)
		assert.Equal(t, domain.EventTriggerStatusTimedOut, trigger.Status)
		w = stepRunByRef(t, runID, "W")
		assert.Equal(t, domain.StepFailed, w.Status)
		assert.Contains(t, w.Error, "event trigger timed out")
		got, err := testStore.GetWorkflowRun(context.Background(), runID)
		require.NoError(t, err)
		assert.Equal(t, domain.WfStatusFailed, got.Status, "the default policy is fail_workflow")
		assert.Equal(t, domain.StepCanceled, stepRunByRef(t, runID, "D").Status)
	})

	for _, policy := range []domain.FailurePolicy{domain.FailWorkflow, domain.SkipDependents, domain.Continue} {
		t.Run("PIPE-120 an approval that times out applies the "+string(policy)+" policy", func(t *testing.T) {
			mustCleanWf(t)
			rig := newPipelineRig(t)
			projectID := "proj-p120-" + newID()
			job := wfCreateJob(t, rig.srv, projectID, "After", "p120-job-"+newID())
			wf := wfCreateWorkflow(t, rig.srv, projectID, "Approval timeout", "p120-wf-"+newID(), []map[string]any{
				{"step_ref": "G", "step_type": "approval", "approval_approvers": []string{"approver@example.com"}, "approval_timeout_secs": 3600, "on_failure": string(policy)},
				{"step_ref": "D", "job_id": asString(t, job, "id"), "depends_on": []string{"G"}},
			})
			run := wfTriggerWorkflow(t, rig.srv, asString(t, wf, "id"), projectID, nil, nil)
			runID := asString(t, run, "id")
			g := stepRunByRef(t, runID, "G")
			require.Equal(t, domain.StepWaiting, g.Status)
			_, err := testEnv.DB.Pool.Exec(context.Background(),
				`UPDATE workflow_step_approvals SET expires_at = NOW() - interval '1 minute' WHERE workflow_step_run_id = $1`, g.ID)
			require.NoError(t, err)

			rig.reaper().ReapOnce(context.Background())
			rig.advance(t)

			approval, err := testStore.GetWorkflowStepApprovalByStepRunID(context.Background(), g.ID)
			require.NoError(t, err)
			assert.Equal(t, "timed_out", approval.Status)
			g = stepRunByRef(t, runID, "G")
			assert.Equal(t, domain.StepFailed, g.Status)
			assert.Equal(t, "approval timed out", g.Error)
			d := stepRunByRef(t, runID, "D")
			got, err := testStore.GetWorkflowRun(context.Background(), runID)
			require.NoError(t, err)
			switch policy {
			case domain.FailWorkflow:
				assert.Equal(t, domain.WfStatusFailed, got.Status)
				assert.Equal(t, domain.StepCanceled, d.Status)
			case domain.SkipDependents:
				assert.Equal(t, domain.StepSkipped, d.Status)
				assert.Equal(t, domain.WfStatusFailed, got.Status, "a failed step with no continue ends the run failed")
			case domain.Continue:
				assert.Equal(t, domain.StepRunning, d.Status, "the dependent starts")
				assert.Equal(t, 1, jobRunCount(t, d.ID))
				assert.Equal(t, domain.WfStatusRunning, got.Status)
			}
		})
	}

	t.Run("PIPE-199 a run created while the pipeline is edited uses a version that exists", func(t *testing.T) {
		mustCleanWf(t)
		rig := newPipelineRig(t)
		projectID := "proj-p199-" + newID()
		job := wfCreateJob(t, rig.srv, projectID, "Job", "p199-job-"+newID())
		wf := wfCreateWorkflow(t, rig.srv, projectID, "Race", "p199-wf-"+newID(), []map[string]any{
			{"step_ref": "A", "job_id": asString(t, job, "id")},
		})
		wfID := asString(t, wf, "id")

		var wg sync.WaitGroup
		runIDs := make(chan string, 40)
		for i := range 20 {
			wg.Add(2)
			go func() {
				defer wg.Done()
				w := wfDoReq(t, rig.srv, http.MethodPatch, "/v1/workflows/"+wfID, mustJSON(t, map[string]any{"description": "edit " + string(rune('a'+i))}))
				assert.Equal(t, http.StatusOK, w.Code, w.Body.String())
			}()
			go func() {
				defer wg.Done()
				w := wfDoReq(t, rig.srv, http.MethodPost, "/v1/workflows/"+wfID+"/trigger", mustJSON(t, map[string]any{"project_id": projectID}))
				if assert.Equal(t, http.StatusCreated, w.Code, w.Body.String()) {
					runIDs <- asString(t, mustDecodeObject(t, w), "id")
				}
			}()
		}
		wg.Wait()
		close(runIDs)

		count := 0
		for id := range runIDs {
			count++
			got, err := testStore.GetWorkflowRun(context.Background(), id)
			require.NoError(t, err)
			steps, err := testStore.ListStepsByWorkflowVersion(context.Background(), wfID, got.WorkflowVersion)
			require.NoError(t, err)
			assert.NotEmpty(t, steps, "run %s: version %d has its steps", id, got.WorkflowVersion)
			assert.NotEmpty(t, stepRunByRef(t, id, "A").ID)
		}
		assert.Equal(t, 20, count)
	})
}
