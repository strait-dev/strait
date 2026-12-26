//go:build integration

package e2e_test

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/approvals"
	"strait/internal/config"
	"strait/internal/domain"
	"strait/internal/pipelines"
	"strait/internal/publicid/publicidtest"
	"strait/internal/rest"
	"strait/internal/testutil"
	"strait/internal/testutil/tasks"
)

// pipelineRig is a real engine, step callback, and API server over the shared
// Postgres. It stands in for the worker that finishes job runs.
type pipelineRig struct {
	srv *rest.Server
	cb  *pipelines.StepCallback
}

func newPipelineRig(t *testing.T) *pipelineRig {
	t.Helper()
	engine := pipelines.NewPipelineEngine(testStore, testQueue, slog.Default())
	cb := pipelines.NewStepCallback(testStore, engine, slog.Default())
	return &pipelineRig{
		srv: pipelineServer(t, engine, cb),
		cb:  cb,
	}
}

// pipelineServer is the pipeline API server wired as production wires it, with
// a transaction pool so a multi-statement handler commits as one unit.
func pipelineServer(t *testing.T, engine *pipelines.PipelineEngine, cb *pipelines.StepCallback) *rest.Server {
	t.Helper()
	return withRunControls(t, closeAfterTest(t, rest.NewServer(rest.ServerDeps{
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
		PipelineEngine:   engine,
		PipelineCallback: cb,
		Approvals:        approvalsOf(t, cb),
		TxPool:           testEnv.DB.Pool,
	})), testQueue, engine, cb)
}

// finishJobStep moves the step's job run to completed and hands it to the
// callback, as the worker does when the endpoint replies.
func (r *pipelineRig) finishJobStep(t *testing.T, runID, stepRef string, status domain.RunStateName) {
	t.Helper()
	ctx := context.Background()
	sr := stepRunByRef(t, runID, stepRef)
	require.NotEmpty(t, sr.JobRunID, "step %s has no job run", stepRef)
	require.NoError(t, testStore.UpdateRunStatus(ctx, sr.JobRunID, domain.RunStateQueued, domain.RunStateRunning, map[string]any{"started_at": time.Now().UTC()}))
	fields := map[string]any{"finished_at": time.Now().UTC()}
	if status == domain.RunStateCompleted {
		fields["result"] = []byte(`{"ok":true}`)
	} else {
		fields["error"] = "forced failure"
		fields["failure_reason"] = testutil.FailureReasonFor(status)
	}
	require.NoError(t, testStore.UpdateRunStatus(ctx, sr.JobRunID, domain.RunStateRunning, status, fields))
	jobRun, err := testStore.GetRun(ctx, sr.JobRunID)
	require.NoError(t, err)
	require.NoError(t, r.cb.OnJobRunTerminal(ctx, jobRun))
}

func stepRunByRef(t *testing.T, runID, stepRef string) domain.PipelineStepRun {
	t.Helper()
	srs, err := testStore.ListStepRunsByPipelineRun(context.Background(), runID, 10000, nil)
	require.NoError(t, err)
	return findStepRunByRef(t, srs, stepRef)
}

func jobRunCount(t *testing.T, stepRunID string) int {
	t.Helper()
	var n int
	require.NoError(t, testEnv.DB.Pool.QueryRow(context.Background(),
		`SELECT COUNT(*) FROM runs WHERE pipeline_step_run_id = $1`, stepRunID).Scan(&n))
	return n
}

// fireTimers fires the timers that are due, as the timer leader does.
func (r *pipelineRig) fireTimers(t *testing.T) {
	t.Helper()
	fireDueTimers(t, r.cb)
}

func fireDueTimers(t *testing.T, cb *pipelines.StepCallback) {
	t.Helper()
	_, err := pipelines.NewTimerDriver(testStore, cb, "", slog.Default(), approvalsOf(t, cb)).FireDue(context.Background())
	assert.NoError(t, err)
}

// approvalsOf is the approvals service of the steps that cb advances.
func approvalsOf(t *testing.T, cb *pipelines.StepCallback) *approvals.Service {
	t.Helper()
	service, err := approvals.New(approvals.Config{
		Permission: domain.PermissionPipelinesWrite, Reads: testStore, Runs: cb.ApprovalRuns(), Channels: approvals.BuiltInChannels(),
	})
	require.NoError(t, err)
	return service
}

// expireApproval moves the approval of a step run, and its timer, to the given
// SQL instant.
func expireApproval(t *testing.T, stepRunID, at string) {
	t.Helper()
	_, err := testEnv.DB.Pool.Exec(context.Background(), `
		WITH moved AS (
			UPDATE approvals SET escalate_at = `+at+` - interval '1 minute', expires_at = `+at+` WHERE pipeline_step_run_id = $1
			RETURNING id, expires_at
		)
		UPDATE timers t SET fire_at = m.expires_at FROM moved m
		WHERE t.kind = 'approval_expiry' AND t.subject_id = m.id::text`, stepRunID)
	require.NoError(t, err)
}

// expireWait moves the event wait of a step run, and its timer, into the past.
func expireWait(t *testing.T, stepRunID string) {
	t.Helper()
	_, err := testEnv.DB.Pool.Exec(context.Background(), `
		WITH moved AS (
			UPDATE run_waits SET expires_at = NOW() - interval '1 minute' WHERE pipeline_step_run_id = $1
			RETURNING id, expires_at
		)
		UPDATE timers t SET fire_at = m.expires_at FROM moved m
		WHERE t.kind = 'event_timeout' AND t.subject_id = m.id`, stepRunID)
	require.NoError(t, err)
}

func TestPipelineRowsE2E(t *testing.T) {
	t.Run("PIPE-089 two parents that finish at the same moment start their dependent once", func(t *testing.T) {
		mustCleanWf(t)
		rig := newPipelineRig(t)
		projectID := testutil.ID("proj-p89-" + newID())
		jobA := wfCreateJob(t, rig.srv, projectID, "A", "p89-a-"+newID())
		jobB := wfCreateJob(t, rig.srv, projectID, "B", "p89-b-"+newID())
		jobC := wfCreateJob(t, rig.srv, projectID, "C", "p89-c-"+newID())

		const pipelines = 12
		runIDs := make([]string, 0, pipelines)
		for i := range pipelines {
			wf := wfCreatePipeline(t, rig.srv, projectID, "Fan-in", "p89-wf-"+newID(), []map[string]any{
				{"step_ref": "A", "job_id": asString(t, jobA, "id")},
				{"step_ref": "B", "job_id": asString(t, jobB, "id")},
				{"step_ref": "C", "job_id": asString(t, jobC, "id"), "depends_on": []string{"A", "B"}},
			})
			run := wfTriggerPipeline(t, rig.srv, asString(t, wf, "id"), projectID, map[string]any{"i": i}, nil)
			runIDs = append(runIDs, asString(t, run, "id"))
		}

		wg := tasks.New(t)
		for _, id := range runIDs {
			for _, ref := range []string{"A", "B"} {
				wg.Go(func() {
					rig.finishJobStep(t, id, ref, domain.RunStateCompleted)
				})
			}
		}
		wg.Wait()

		for _, id := range runIDs {
			c := stepRunByRef(t, id, "C")
			assert.Equal(t, domain.StepRunning, c.Status, "run %s: dependent started", id)
			assert.Equal(t, 1, jobRunCount(t, c.ID), "run %s: exactly one job run for the dependent", id)
		}
	})

	t.Run("PIPE-107 a wait that times out fails its step and the failure policy applies", func(t *testing.T) {
		mustCleanWf(t)
		rig := newPipelineRig(t)
		projectID := testutil.ID("proj-p107-" + newID())
		job := wfCreateJob(t, rig.srv, projectID, "After", "p107-job-"+newID())
		wf := wfCreatePipeline(t, rig.srv, projectID, "Wait timeout", "p107-wf-"+newID(), []map[string]any{
			{"step_ref": "W", "step_type": "wait_for_event", "event_key": "p107:" + newID(), "event_timeout_secs": 60},
			{"step_ref": "D", "job_id": asString(t, job, "id"), "depends_on": []string{"W"}},
		})
		run := wfTriggerPipeline(t, rig.srv, asString(t, wf, "id"), projectID, nil, nil)
		runID := asString(t, run, "id")
		w := stepRunByRef(t, runID, "W")
		require.Equal(t, domain.StepWaiting, w.Status)
		expireWait(t, w.ID)

		rig.fireTimers(t)

		trigger, err := testStore.GetEventTriggerByStepRunID(context.Background(), w.ID)
		require.NoError(t, err)
		require.NotNil(t, trigger)
		assert.Equal(t, domain.EventTriggerStatusTimedOut, trigger.Status)
		w = stepRunByRef(t, runID, "W")
		assert.Equal(t, domain.StepFailed, w.Status)
		assert.Contains(t, w.Error, "event trigger timed out")
		got, err := testStore.GetPipelineRun(context.Background(), runID)
		require.NoError(t, err)
		assert.Equal(t, domain.WfStatusFailed, got.Status, "the default policy is fail_pipeline")
		assert.Equal(t, domain.StepCanceled, stepRunByRef(t, runID, "D").Status)
	})

	for _, policy := range []domain.FailurePolicy{domain.FailPipeline, domain.SkipDependents, domain.Continue} {
		t.Run("PIPE-120 an approval that times out applies the "+string(policy)+" policy", func(t *testing.T) {
			mustCleanWf(t)
			rig := newPipelineRig(t)
			projectID := testutil.ID("proj-p120-" + newID())
			job := wfCreateJob(t, rig.srv, projectID, "After", "p120-job-"+newID())
			wf := wfCreatePipeline(t, rig.srv, projectID, "Approval timeout", "p120-wf-"+newID(), []map[string]any{
				{"step_ref": "G", "step_type": "approval", "approval_approvers": []string{"approver@example.com"}, "approval_timeout_secs": 3600, "on_failure": string(policy)},
				{"step_ref": "D", "job_id": asString(t, job, "id"), "depends_on": []string{"G"}},
			})
			run := wfTriggerPipeline(t, rig.srv, asString(t, wf, "id"), projectID, nil, nil)
			runID := asString(t, run, "id")
			g := stepRunByRef(t, runID, "G")
			require.Equal(t, domain.StepWaiting, g.Status)
			expireApproval(t, g.ID, "NOW() - interval '1 minute'")

			rig.fireTimers(t)

			var state string
			require.NoError(t, testEnv.DB.Pool.QueryRow(context.Background(),
				`SELECT state FROM approvals WHERE pipeline_step_run_id = $1`, g.ID).Scan(&state))
			assert.Equal(t, approvals.StateExpired, state)
			g = stepRunByRef(t, runID, "G")
			assert.Equal(t, domain.StepFailed, g.Status)
			assert.Equal(t, "approval timed out", g.Error)
			d := stepRunByRef(t, runID, "D")
			got, err := testStore.GetPipelineRun(context.Background(), runID)
			require.NoError(t, err)
			switch policy {
			case domain.FailPipeline:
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
		projectID := testutil.ID("proj-p199-" + newID())
		job := wfCreateJob(t, rig.srv, projectID, "Job", "p199-job-"+newID())
		wf := wfCreatePipeline(t, rig.srv, projectID, "Race", "p199-wf-"+newID(), []map[string]any{
			{"step_ref": "A", "job_id": asString(t, job, "id")},
		})
		wfID := asString(t, wf, "id")

		wg := tasks.New(t)
		runIDs := make(chan string, 40)
		for i := range 20 {
			wg.Go(func() {
				w := wfDoReq(t, rig.srv, http.MethodPatch, "/v2/pipelines/"+wfID, mustJSON(t, map[string]any{"description": "edit " + string(rune('a'+i))}))
				assert.Equal(t, http.StatusOK, w.Code, w.Body.String())
			})
			wg.Go(func() {
				w := wfDoReq(t, rig.srv, http.MethodPost, "/v2/pipelines/"+wfID+"/trigger", mustJSON(t, map[string]any{"project_id": projectID}))
				if assert.Equal(t, http.StatusCreated, w.Code, w.Body.String()) {
					runIDs <- asString(t, mustDecodeObject(t, w), "id")
				}
			})
		}
		wg.Wait()
		close(runIDs)

		count := 0
		for id := range runIDs {
			count++
			got, err := testStore.GetPipelineRun(context.Background(), id)
			require.NoError(t, err)
			steps, err := testStore.ListStepsByPipelineVersion(context.Background(), wfID, got.PipelineVersion)
			require.NoError(t, err)
			assert.NotEmpty(t, steps, "run %s: version %d has its steps", id, got.PipelineVersion)
			assert.NotEmpty(t, stepRunByRef(t, id, "A").ID)
		}
		assert.Equal(t, 20, count)
	})
}

func TestPipelineTriggerIdempotencyE2E(t *testing.T) {
	ctx := context.Background()

	t.Run("PIPE-065 a repeated trigger with the same key inside 24 hours returns the existing run", func(t *testing.T) {
		mustCleanWf(t)
		rig := newPipelineRig(t)
		projectID := testutil.ID("proj-p65-" + newID())
		job := wfCreateJob(t, rig.srv, projectID, "A", "p65-job-"+newID())
		wf := wfCreatePipeline(t, rig.srv, projectID, "Idem", "p65-wf-"+newID(), []map[string]any{
			{"step_ref": "A", "job_id": asString(t, job, "id")},
		})
		wfID := asString(t, wf, "id")
		key := "key-" + newID()
		trigger := func() *httptest.ResponseRecorder {
			req := authedRequest(http.MethodPost, "/v2/pipelines/"+wfID+"/trigger", mustJSON(t, map[string]any{"project_id": projectID}), projectID)
			req.Header.Set("X-Actor-Id", "test:e2e-actor")
			req.Header.Set("Idempotency-Key", key)
			w := httptest.NewRecorder()
			publicidtest.Customer(rig.srv).ServeHTTP(w, req)
			return w
		}
		countRuns := func() int {
			var n int
			require.NoError(t, testEnv.DB.Pool.QueryRow(ctx, `SELECT COUNT(*) FROM runs WHERE kind = 'pipeline' AND definition_id = $1`, wfID).Scan(&n))
			return n
		}

		first := trigger()
		require.Equal(t, http.StatusCreated, first.Code, first.Body.String())
		second := trigger()
		require.Equal(t, http.StatusCreated, second.Code, second.Body.String())

		assert.Equal(t, "true", second.Header().Get("Idempotency-Replayed"))
		assert.Equal(t, asString(t, mustDecodeObject(t, first), "id"), asString(t, mustDecodeObject(t, second), "id"), "the existing run is returned")
		assert.Equal(t, 1, countRuns(), "the repeat created no run")

		var ttl time.Duration
		require.NoError(t, testEnv.DB.Pool.QueryRow(ctx,
			`SELECT MAX(expires_at) - NOW() FROM idempotency_keys WHERE project_id = $1`, projectID).Scan(&ttl))
		assert.InDelta(t, (24 * time.Hour).Seconds(), ttl.Seconds(), 120, "the key is kept for 24 hours")

		_, err := testEnv.DB.Pool.Exec(ctx, `UPDATE idempotency_keys SET expires_at = NOW() - interval '1 minute' WHERE project_id = $1`, projectID)
		require.NoError(t, err)
		third := trigger()
		require.Equal(t, http.StatusCreated, third.Code, third.Body.String())
		assert.Equal(t, 2, countRuns(), "after the key expires the same key starts a new run")
	})
}

func TestPipelineNoChangeSaveE2E(t *testing.T) {
	ctx := context.Background()

	t.Run("PIPE-023 saving a pipeline with the same definition keeps its version and snapshots", func(t *testing.T) {
		mustCleanWf(t)
		rig := newPipelineRig(t)
		projectID := testutil.ID("proj-p23-" + newID())
		jobA := wfCreateJob(t, rig.srv, projectID, "A", "p23-a-"+newID())
		jobB := wfCreateJob(t, rig.srv, projectID, "B", "p23-b-"+newID())
		steps := []map[string]any{
			{"step_ref": "A", "job_id": asString(t, jobA, "id")},
			{"step_ref": "B", "job_id": asString(t, jobB, "id"), "depends_on": []string{"A"}},
		}
		wf := wfCreatePipeline(t, rig.srv, projectID, "Same", "p23-wf-"+newID(), steps)
		wfID := asString(t, wf, "id")
		versionOf := func() (int, int) {
			var version, snapshots int
			require.NoError(t, testEnv.DB.Pool.QueryRow(ctx, `SELECT version FROM pipelines WHERE id = $1`, wfID).Scan(&version))
			require.NoError(t, testEnv.DB.Pool.QueryRow(ctx, `SELECT COUNT(*) FROM pipeline_versions WHERE pipeline_id = $1`, wfID).Scan(&snapshots))
			return version, snapshots
		}
		version, snapshots := versionOf()

		w := wfDoReq(t, rig.srv, http.MethodPatch, "/v2/pipelines/"+wfID, mustJSON(t, map[string]any{"name": "Same", "steps": steps}))
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())

		gotVersion, gotSnapshots := versionOf()
		assert.Equal(t, version, gotVersion, "no new version")
		assert.Equal(t, snapshots, gotSnapshots, "no new snapshot")

		w = wfDoReq(t, rig.srv, http.MethodPatch, "/v2/pipelines/"+wfID, mustJSON(t, map[string]any{"description": "now different"}))
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		gotVersion, _ = versionOf()
		assert.Equal(t, version+1, gotVersion, "a real change still cuts a version")
	})
}

func TestPipelineUndoE2E(t *testing.T) {
	t.Run("E2E-027 a step that fails after an approval undoes the steps before it in reverse", func(t *testing.T) {
		mustCleanWf(t)
		ctx := context.Background()
		rig := newPipelineRig(t)
		projectID := testutil.ID("proj-e27-" + newID())
		jobs := map[string]string{}
		for _, name := range []string{"charge", "refund", "ship", "recall", "notify"} {
			jobs[name] = asString(t, wfCreateJob(t, rig.srv, projectID, name, "e27-"+name+"-"+newID()), "id")
		}
		wf := wfCreatePipeline(t, rig.srv, projectID, "Order", "e27-wf-"+newID(), []map[string]any{
			{"step_ref": "charge", "job_id": jobs["charge"], "undo_job_id": jobs["refund"]},
			{"step_ref": "ok", "step_type": "approval", "approval_approvers": []string{"approver@example.com"}, "approval_timeout_secs": 3600, "depends_on": []string{"charge"}},
			{"step_ref": "ship", "job_id": jobs["ship"], "undo_job_id": jobs["recall"], "depends_on": []string{"ok"}},
			{"step_ref": "notify", "job_id": jobs["notify"], "depends_on": []string{"ship"}},
		})
		runID := asString(t, wfTriggerPipeline(t, rig.srv, asString(t, wf, "id"), projectID, nil, nil), "id")

		rig.finishJobStep(t, runID, "charge", domain.RunStateCompleted)
		_, err := testEnv.DB.Pool.Exec(ctx, `
			WITH role AS (
				INSERT INTO project_roles (project_id, name, permissions) VALUES ($1, 'approver', ARRAY[$2::text]) RETURNING id
			)
			INSERT INTO project_member_roles (project_id, user_id, role_id) SELECT $1, 'approver@example.com', id FROM role`,
			projectID, domain.PermissionPipelinesWrite)
		require.NoError(t, err)
		var approvalID string
		require.NoError(t, testEnv.DB.Pool.QueryRow(ctx, `SELECT id::text FROM approvals WHERE project_id = $1`, projectID).Scan(&approvalID))
		approve := authedRequest(http.MethodPost, "/v2/approvals/"+approvalID+"/decide",
			`{"verdict":"approve","reason_code":"approved_as_requested"}`, projectID)
		approve.Header.Set("X-Actor-Id", "approver@example.com")
		w := httptest.NewRecorder()
		publicidtest.Customer(rig.srv).ServeHTTP(w, approve)
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		rig.finishJobStep(t, runID, "ship", domain.RunStateCompleted)
		rig.finishJobStep(t, runID, "notify", domain.RunStateFailed)

		w = wfDoReqIn(rig.srv, projectID, http.MethodPost, "/v2/runs/"+runID+"/undo", "")
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		assert.Contains(t, w.Body.String(), `"undo_status":"running"`)
		rig.fireTimers(t)
		for _, undo := range []string{"recall", "refund"} {
			var jobRunID string
			require.NoError(t, testEnv.DB.Pool.QueryRow(ctx,
				`SELECT id::text FROM runs WHERE definition_id = $1 AND state = 'queued'`, jobs[undo]).Scan(&jobRunID), "the turn of %s", undo)
			require.NoError(t, testStore.UpdateRunStatus(ctx, jobRunID, domain.RunStateQueued, domain.RunStateRunning, map[string]any{"started_at": time.Now().UTC()}))
			require.NoError(t, testStore.UpdateRunStatus(ctx, jobRunID, domain.RunStateRunning, domain.RunStateCompleted, map[string]any{"finished_at": time.Now().UTC()}))
			run, err := testStore.GetRun(ctx, jobRunID)
			require.NoError(t, err)
			require.NoError(t, rig.cb.OnJobRunTerminal(ctx, run))
			rig.fireTimers(t)
		}

		w = wfDoReqIn(rig.srv, projectID, http.MethodGet, "/v2/runs/"+runID, "")
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		run := mustDecodeObject(t, w)
		assert.Equal(t, "failed", asString(t, run, "status"))
		assert.Equal(t, "done", asString(t, asObject(t, run, "pipeline"), "undo_status"))
		assert.Equal(t, "job_error", asString(t, run, "failure_reason"))

		w = wfDoReqIn(rig.srv, projectID, http.MethodGet, "/v2/runs/"+runID+"/undo-plan", "")
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		var plan pipelines.UndoPlan
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), &plan))
		require.Len(t, plan.Steps, 2)
		assert.Equal(t, []string{"ship", "charge"}, []string{plan.Steps[0].StepRef, plan.Steps[1].StepRef})
		for _, step := range plan.Steps {
			assert.Equal(t, domain.CompensationCompleted, step.Status)
		}
	})
}

func wfDoReqIn(srv *rest.Server, projectID, method, path, body string) *httptest.ResponseRecorder {
	w := httptest.NewRecorder()
	publicidtest.Customer(srv).ServeHTTP(w, authedRequest(method, path, body, projectID))
	return w
}
