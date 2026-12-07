//go:build integration

package e2e_test

import (
	"context"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync"
	"testing"
	"time"

	"strait/internal/api"
	"strait/internal/config"
	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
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
	return closeAfterTest(t, api.NewServer(api.ServerDeps{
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
	}))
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
		`SELECT COUNT(*) FROM runs WHERE workflow_step_run_id = $1`, stepRunID).Scan(&n))
	return n
}

// fireTimers fires the timers that are due, as the timer leader does.
func (r *pipelineRig) fireTimers(t *testing.T) {
	t.Helper()
	fireDueTimers(t, r.cb)
}

func fireDueTimers(t *testing.T, cb *workflow.StepCallback) {
	t.Helper()
	_, err := workflow.NewTimerDriver(testStore, cb, "", slog.Default()).FireDue(context.Background())
	assert.NoError(t, err)
}

// expireApproval moves the approval of a step run, and its timer, to the given
// SQL instant.
func expireApproval(t *testing.T, stepRunID, at string) {
	t.Helper()
	_, err := testEnv.DB.Pool.Exec(context.Background(), `
		WITH moved AS (
			UPDATE workflow_step_approvals SET expires_at = `+at+` WHERE workflow_step_run_id = $1
			RETURNING id, expires_at
		)
		UPDATE timers t SET fire_at = m.expires_at FROM moved m
		WHERE t.kind = 'approval_timeout' AND t.subject_id = m.id`, stepRunID)
	require.NoError(t, err)
}

// expireWait moves the event wait of a step run, and its timer, into the past.
func expireWait(t *testing.T, stepRunID string) {
	t.Helper()
	_, err := testEnv.DB.Pool.Exec(context.Background(), `
		WITH moved AS (
			UPDATE event_triggers SET expires_at = NOW() - interval '1 minute' WHERE workflow_step_run_id = $1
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
					rig.finishJobStep(t, id, ref, domain.RunStateCompleted)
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
		projectID := testutil.ID("proj-p107-" + newID())
		job := wfCreateJob(t, rig.srv, projectID, "After", "p107-job-"+newID())
		wf := wfCreateWorkflow(t, rig.srv, projectID, "Wait timeout", "p107-wf-"+newID(), []map[string]any{
			{"step_ref": "W", "step_type": "wait_for_event", "event_key": "p107:" + newID(), "event_timeout_secs": 60},
			{"step_ref": "D", "job_id": asString(t, job, "id"), "depends_on": []string{"W"}},
		})
		run := wfTriggerWorkflow(t, rig.srv, asString(t, wf, "id"), projectID, nil, nil)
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
		got, err := testStore.GetWorkflowRun(context.Background(), runID)
		require.NoError(t, err)
		assert.Equal(t, domain.WfStatusFailed, got.Status, "the default policy is fail_workflow")
		assert.Equal(t, domain.StepCanceled, stepRunByRef(t, runID, "D").Status)
	})

	for _, policy := range []domain.FailurePolicy{domain.FailWorkflow, domain.SkipDependents, domain.Continue} {
		t.Run("PIPE-120 an approval that times out applies the "+string(policy)+" policy", func(t *testing.T) {
			mustCleanWf(t)
			rig := newPipelineRig(t)
			projectID := testutil.ID("proj-p120-" + newID())
			job := wfCreateJob(t, rig.srv, projectID, "After", "p120-job-"+newID())
			wf := wfCreateWorkflow(t, rig.srv, projectID, "Approval timeout", "p120-wf-"+newID(), []map[string]any{
				{"step_ref": "G", "step_type": "approval", "approval_approvers": []string{"approver@example.com"}, "approval_timeout_secs": 3600, "on_failure": string(policy)},
				{"step_ref": "D", "job_id": asString(t, job, "id"), "depends_on": []string{"G"}},
			})
			run := wfTriggerWorkflow(t, rig.srv, asString(t, wf, "id"), projectID, nil, nil)
			runID := asString(t, run, "id")
			g := stepRunByRef(t, runID, "G")
			require.Equal(t, domain.StepWaiting, g.Status)
			expireApproval(t, g.ID, "NOW() - interval '1 minute'")

			rig.fireTimers(t)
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
		projectID := testutil.ID("proj-p199-" + newID())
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

// approvalGate creates a workflow with an approval gate and one dependent job
// step, triggers it, and returns the run id and the gate step run.
func (r *pipelineRig) approvalGate(t *testing.T, projectID string, approvers []string, timeoutSecs int) (string, domain.WorkflowStepRun) {
	t.Helper()
	job := wfCreateJob(t, r.srv, projectID, "After", "appr-job-"+newID())
	wf := wfCreateWorkflow(t, r.srv, projectID, "Gate", "appr-wf-"+newID(), []map[string]any{
		{"step_ref": "G", "step_type": "approval", "approval_approvers": approvers, "approval_timeout_secs": timeoutSecs},
		{"step_ref": "D", "job_id": asString(t, job, "id"), "depends_on": []string{"G"}},
	})
	run := wfTriggerWorkflow(t, r.srv, asString(t, wf, "id"), projectID, nil, nil)
	runID := asString(t, run, "id")
	g := stepRunByRef(t, runID, "G")
	require.Equal(t, domain.StepWaiting, g.Status)
	return runID, g
}

func TestApprovalRowsE2E(t *testing.T) {
	ctx := context.Background()

	t.Run("APPR-028 approve and reject at the same moment end in exactly one decision", func(t *testing.T) {
		mustCleanWf(t)
		rig := newPipelineRig(t)
		for round := range 8 {
			projectID := testutil.ID("proj-a28-" + newID())
			runID, g := rig.approvalGate(t, projectID, []string{"ann@example.com"}, 3600)

			var wg sync.WaitGroup
			errs := make([]error, 2)
			start := make(chan struct{})
			wg.Add(2)
			go func() {
				defer wg.Done()
				<-start
				errs[0] = rig.cb.ApproveStep(ctx, runID, "G", "ann@example.com")
			}()
			go func() {
				defer wg.Done()
				<-start
				errs[1] = rig.cb.SkipStep(ctx, runID, "G", "not needed", "ann@example.com")
			}()
			close(start)
			wg.Wait()

			wins := 0
			for _, e := range errs {
				if e == nil {
					wins++
				}
			}
			require.Equal(t, 1, wins, "round %d: exactly one decision wins, got %v", round, errs)

			approval, err := testStore.GetWorkflowStepApprovalByStepRunID(ctx, g.ID)
			require.NoError(t, err)
			step := stepRunByRef(t, runID, "G")
			if errs[0] == nil {
				assert.Equal(t, domain.StepCompleted, step.Status, "round %d: approve won", round)
				assert.Equal(t, domain.ApprovalStatusApproved, approval.Status, "round %d", round)
			} else {
				assert.Equal(t, domain.StepSkipped, step.Status, "round %d: the skip won", round)
			}
			d := stepRunByRef(t, runID, "D")
			assert.Equal(t, 1, jobRunCount(t, d.ID), "round %d: the dependent runs once", round)
		}
	})

	t.Run("APPR-029 approve at the moment of expiry ends approved or timed out, never both", func(t *testing.T) {
		mustCleanWf(t)
		rig := newPipelineRig(t)
		for round := range 8 {
			projectID := testutil.ID("proj-a29-" + newID())
			runID, g := rig.approvalGate(t, projectID, []string{"ann@example.com"}, 3600)
			expireApproval(t, g.ID, "NOW() - interval '1 second'")

			var wg sync.WaitGroup
			var approveErr error
			start := make(chan struct{})
			wg.Add(2)
			go func() {
				defer wg.Done()
				<-start
				approveErr = rig.cb.ApproveStep(ctx, runID, "G", "ann@example.com")
			}()
			go func() {
				defer wg.Done()
				<-start
				rig.fireTimers(t)
			}()
			close(start)
			wg.Wait()

			approval, err := testStore.GetWorkflowStepApprovalByStepRunID(ctx, g.ID)
			require.NoError(t, err)
			step := stepRunByRef(t, runID, "G")
			switch approval.Status {
			case domain.ApprovalStatusApproved:
				require.NoError(t, approveErr, "round %d", round)
				assert.Equal(t, domain.StepCompleted, step.Status, "round %d: the loser changed nothing", round)
				assert.Empty(t, step.Error, "round %d", round)
			case "timed_out":
				require.Error(t, approveErr, "round %d: a late approval is refused", round)
				assert.Equal(t, domain.StepFailed, step.Status, "round %d", round)
				assert.Equal(t, "approval timed out", step.Error, "round %d", round)
				assert.Empty(t, approval.ApprovedBy, "round %d: the loser recorded no approver", round)
			default:
				t.Fatalf("round %d: approval ended %q", round, approval.Status)
			}
		}
	})

	t.Run("APPR-037 one second before expiry the approval is still pending and its timer not due", func(t *testing.T) {
		mustCleanWf(t)
		rig := newPipelineRig(t)
		_, g := rig.approvalGate(t, testutil.ID("proj-a37-"+newID()), []string{"ann@example.com"}, 3600)

		assert.False(t, approvalTimerDueAt(t, g.ID, "NOW() + interval '1 second'"))
		approval, err := testStore.GetWorkflowStepApprovalByStepRunID(ctx, g.ID)
		require.NoError(t, err)
		assert.Equal(t, domain.ApprovalStatusPending, approval.Status)
	})

	t.Run("APPR-038 exactly at expiry the approval expires and the timeout applies once", func(t *testing.T) {
		mustCleanWf(t)
		rig := newPipelineRig(t)
		runID, g := rig.approvalGate(t, testutil.ID("proj-a38-"+newID()), []string{"ann@example.com"}, 3600)

		require.True(t, approvalTimerDueAt(t, g.ID, "NOW()"), "the boundary itself is due")

		expireApproval(t, g.ID, "NOW()")
		rig.fireTimers(t)
		first := stepRunByRef(t, runID, "G")
		require.Equal(t, domain.StepFailed, first.Status)
		rig.fireTimers(t)

		second := stepRunByRef(t, runID, "G")
		assert.Equal(t, first.FinishedAt, second.FinishedAt, "a second pass does not apply the timeout again")
		approval, err := testStore.GetWorkflowStepApprovalByStepRunID(ctx, g.ID)
		require.NoError(t, err)
		assert.Equal(t, "timed_out", approval.Status)
	})

	t.Run("APPR-046 a 10 minute and a 7 day timeout put the reminder at the halfway point", func(t *testing.T) {
		mustCleanWf(t)
		rig := newPipelineRig(t)
		cases := []struct {
			name      string
			timeout   time.Duration
			elapsed   time.Duration
			wantListe bool
		}{
			{"10 minutes before halfway", 10 * time.Minute, 4 * time.Minute, false},
			{"10 minutes after halfway", 10 * time.Minute, 6 * time.Minute, true},
			{"7 days before halfway", 7 * 24 * time.Hour, 83 * time.Hour, false},
			{"7 days after halfway", 7 * 24 * time.Hour, 85 * time.Hour, true},
		}
		for _, tc := range cases {
			_, g := rig.approvalGate(t, testutil.ID("proj-a46-"+newID()), []string{"ann@example.com"}, 3600)
			_, err := testEnv.DB.Pool.Exec(ctx, `
				UPDATE workflow_step_approvals
				SET requested_at = NOW() - make_interval(secs => $2),
				    expires_at = NOW() - make_interval(secs => $2) + make_interval(secs => $3)
				WHERE workflow_step_run_id = $1`, g.ID, tc.elapsed.Seconds(), tc.timeout.Seconds())
			require.NoError(t, err)

			due, err := testStore.ListApprovalsPastReminderPoint(ctx)
			require.NoError(t, err)
			found := false
			for _, a := range due {
				if a.WorkflowStepRunID == g.ID {
					found = true
				}
			}
			assert.Equal(t, tc.wantListe, found, tc.name)
		}
	})
}

// approvalTimerDueAt sets the approval timer to the given SQL instant and takes
// what is due in the same transaction. NOW() is fixed for a transaction, so the
// boundary is exact.
func approvalTimerDueAt(t *testing.T, stepRunID, at string) bool {
	t.Helper()
	ctx := context.Background()
	tx, err := testEnv.DB.Pool.Begin(ctx)
	require.NoError(t, err)
	defer func() { _ = tx.Rollback(ctx) }()
	var approvalID string
	require.NoError(t, tx.QueryRow(ctx, `
		UPDATE timers SET fire_at = `+at+`
		WHERE kind = 'approval_timeout'
		  AND subject_id = (SELECT id FROM workflow_step_approvals WHERE workflow_step_run_id = $1)
		RETURNING subject_id`, stepRunID).Scan(&approvalID))
	due, err := store.New(tx).TakeDueTimers(ctx, 100)
	require.NoError(t, err)
	return slices.ContainsFunc(due, func(timer store.Timer) bool {
		return timer.Kind == store.TimerApprovalTimeout && timer.SubjectID == approvalID
	})
}

func TestPipelineTriggerIdempotencyE2E(t *testing.T) {
	ctx := context.Background()

	t.Run("PIPE-065 a repeated trigger with the same key inside 24 hours returns the existing run", func(t *testing.T) {
		mustCleanWf(t)
		rig := newPipelineRig(t)
		projectID := testutil.ID("proj-p65-" + newID())
		job := wfCreateJob(t, rig.srv, projectID, "A", "p65-job-"+newID())
		wf := wfCreateWorkflow(t, rig.srv, projectID, "Idem", "p65-wf-"+newID(), []map[string]any{
			{"step_ref": "A", "job_id": asString(t, job, "id")},
		})
		wfID := asString(t, wf, "id")
		key := "key-" + newID()
		trigger := func() *httptest.ResponseRecorder {
			req := authedRequest(http.MethodPost, "/v1/workflows/"+wfID+"/trigger", mustJSON(t, map[string]any{"project_id": projectID}), projectID)
			req.Header.Set("X-Actor-Id", "test:e2e-actor")
			req.Header.Set("Idempotency-Key", key)
			w := httptest.NewRecorder()
			rig.srv.ServeHTTP(w, req)
			return w
		}
		countRuns := func() int {
			var n int
			require.NoError(t, testEnv.DB.Pool.QueryRow(ctx, `SELECT COUNT(*) FROM workflow_runs WHERE workflow_id = $1`, wfID).Scan(&n))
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
		wf := wfCreateWorkflow(t, rig.srv, projectID, "Same", "p23-wf-"+newID(), steps)
		wfID := asString(t, wf, "id")
		versionOf := func() (int, int) {
			var version, snapshots int
			require.NoError(t, testEnv.DB.Pool.QueryRow(ctx, `SELECT version FROM workflows WHERE id = $1`, wfID).Scan(&version))
			require.NoError(t, testEnv.DB.Pool.QueryRow(ctx, `SELECT COUNT(*) FROM workflow_versions WHERE workflow_id = $1`, wfID).Scan(&snapshots))
			return version, snapshots
		}
		version, snapshots := versionOf()

		w := wfDoReq(t, rig.srv, http.MethodPatch, "/v1/workflows/"+wfID, mustJSON(t, map[string]any{"name": "Same", "steps": steps}))
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())

		gotVersion, gotSnapshots := versionOf()
		assert.Equal(t, version, gotVersion, "no new version")
		assert.Equal(t, snapshots, gotSnapshots, "no new snapshot")

		w = wfDoReq(t, rig.srv, http.MethodPatch, "/v1/workflows/"+wfID, mustJSON(t, map[string]any{"description": "now different"}))
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		gotVersion, _ = versionOf()
		assert.Equal(t, version+1, gotVersion, "a real change still cuts a version")
	})
}
