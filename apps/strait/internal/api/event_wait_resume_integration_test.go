//go:build integration

package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/sourcegraph/conc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
	"strait/internal/workflow"
)

// movesOnAfterList lets the listed run be resumed and wait again before the repair acts on
// what it read.
type movesOnAfterList struct {
	*store.Queries
	moveOn func()
}

func (s movesOnAfterList) ListReceivedEventTriggersWithStaleSteps(ctx context.Context) ([]domain.EventTrigger, error) {
	triggers, err := s.Queries.ListReceivedEventTriggersWithStaleSteps(ctx)
	s.moveOn()
	return triggers, err
}

// stepWait is a workflow step that waits for an event, as the engine leaves it.
type stepWait struct {
	workflowRunID, stepRunID, eventKey string
}

// stepWaitState is what a send has left on a step wait.
type stepWaitState struct {
	Wait   string
	Step   domain.StepRunStatus
	Output string
}

func (f *spawnFixture) newStepWait(t *testing.T, workflowStatus domain.WorkflowRunStatus) stepWait {
	t.Helper()
	ctx := context.Background()
	workflow := testutil.MustCreateWorkflow(t, ctx, f.q, &testutil.WorkflowOpts{ProjectID: &f.job.ProjectID})
	step := testutil.MustCreateWorkflowStep(t, ctx, f.q, workflow.ID, &testutil.WorkflowStepOpts{JobID: &f.job.ID})
	run := testutil.MustCreateWorkflowRun(t, ctx, f.q, workflow.ID,
		&testutil.WorkflowRunOpts{ProjectID: &f.job.ProjectID, Status: &workflowStatus})
	waiting := domain.StepWaiting
	stepRun := testutil.MustCreateWorkflowStepRun(t, ctx, f.q, run.ID, step.ID, &testutil.WorkflowStepRunOpts{Status: &waiting})
	got := stepWait{workflowRunID: run.ID, stepRunID: stepRun.ID, eventKey: "step:" + stepRun.ID}
	require.NoError(t, f.q.CreateEventTrigger(ctx, &domain.EventTrigger{
		ID:                uuid.Must(uuid.NewV7()).String(),
		EventKey:          got.eventKey,
		ProjectID:         f.job.ProjectID,
		SourceType:        domain.EventSourceWorkflowStep,
		WorkflowRunID:     run.ID,
		WorkflowStepRunID: stepRun.ID,
		Status:            domain.EventTriggerStatusWaiting,
		TimeoutSecs:       300,
		RequestedAt:       time.Now(),
		ExpiresAt:         time.Now().Add(5 * time.Minute),
	}))
	return got
}

func (f *spawnFixture) readStepWait(t *testing.T, w stepWait) stepWaitState {
	t.Helper()
	var got stepWaitState
	require.NoError(t, f.db.Pool.QueryRow(context.Background(), `
		SELECT t.status, s.status, COALESCE(s.output::text, '')
		FROM event_triggers t JOIN workflow_step_runs s ON s.id = t.workflow_step_run_id
		WHERE s.id = $1`, w.stepRunID).Scan(&got.Wait, &got.Step, &got.Output))
	return got
}

func (f *spawnFixture) send(t *testing.T, eventKey, body string) *httptest.ResponseRecorder {
	t.Helper()
	w := httptest.NewRecorder()
	f.srv.ServeHTTP(w, authedProjectRequest(http.MethodPost, "/v1/events/"+eventKey+"/send", body, f.job.ProjectID))
	return w
}

func (f *spawnFixture) sendByPrefix(t *testing.T, prefix, body string) *httptest.ResponseRecorder {
	t.Helper()
	w := httptest.NewRecorder()
	f.srv.ServeHTTP(w, authedProjectRequest(http.MethodPost, "/v1/events/prefix/"+prefix+"/send", body, f.job.ProjectID))
	return w
}

// restart claims a queued run again and stamps its start with the database's clock.
func (f *spawnFixture) restart(t *testing.T, runID string) {
	t.Helper()
	ctx := context.Background()
	require.NoError(t, f.q.UpdateRunStatus(ctx, runID, domain.RunStateQueued, domain.RunStateRunning, nil))
	_, err := f.db.Pool.Exec(ctx, `UPDATE runs SET started_at = now() WHERE id = $1`, runID)
	require.NoError(t, err)
}

// TestIntegration_EventWaitResume pins that a received event and the run it resumes commit
// together, and that the repair acts only on what holds under the run's row lock.
func TestIntegration_EventWaitResume(t *testing.T) {
	ctx := context.Background()
	f := newSpawnFixture(t, "")
	wait := func(t *testing.T, runID string) *domain.EventTrigger {
		t.Helper()
		trigger, err := f.q.GetEventTriggerByEventKeyForProject(ctx, "order:"+runID, f.job.ProjectID)
		require.NoError(t, err)
		return trigger
	}

	t.Run("SDK-092 a send by prefix resumes the waiting run with the payload", func(t *testing.T) {
		parent := f.newParent(t)
		f.mustWaitForEvent(t, parent.ID)

		w := f.sendByPrefix(t, "order:"+parent.ID, `{"payload":{"paid":true}}`)

		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		assert.Contains(t, w.Body.String(), `"resolved":1`)
		assert.Equal(t, awaitedWrites{Parent: domain.RunStateQueued, Total: 1}, f.read(t, parent.ID))
		var payload string
		require.NoError(t, f.db.Pool.QueryRow(ctx,
			`SELECT state::text FROM run_checkpoints WHERE run_id = $1 AND source = 'event_trigger'`, parent.ID).Scan(&payload))
		assert.JSONEq(t, `{"paid":true}`, payload)
		assert.NotEmpty(t, wait(t, parent.ID).SentBy)
	})

	t.Run("SDK-093 a send to a run that is not waiting answers a typed conflict", func(t *testing.T) {
		parent := f.newParent(t)
		f.mustWaitForEvent(t, parent.ID)
		require.NoError(t, f.q.UpdateRunStatus(ctx, parent.ID, domain.RunStateWaiting, domain.RunStateQueued, nil))

		w := f.send(t, "order:"+parent.ID, `{"payload":{}}`)

		require.Equal(t, http.StatusConflict, w.Code, w.Body.String())
		var body struct {
			Error struct {
				Code      string `json:"code"`
				State     string `json:"state"`
				Operation string `json:"operation"`
			} `json:"error"`
		}
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), &body))
		assert.Equal(t, "invalid_run_state", body.Error.Code)
		assert.Equal(t, "queued", body.Error.State)
		assert.Equal(t, "send_event", body.Error.Operation)
		assert.Equal(t, awaitedWrites{Parent: domain.RunStateQueued, Waiting: 1, Total: 1}, f.read(t, parent.ID))
	})

	t.Run("SDK-092 a send by prefix keeps the wait of a run that cannot resume", func(t *testing.T) {
		parent := f.newParent(t)
		f.mustWaitForEvent(t, parent.ID)
		require.NoError(t, f.q.UpdateRunStatus(ctx, parent.ID, domain.RunStateWaiting, domain.RunStateQueued, nil))

		w := f.sendByPrefix(t, "order:"+parent.ID, `{"payload":{}}`)

		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		assert.Contains(t, w.Body.String(), `"resolved":0`)
		assert.Equal(t, awaitedWrites{Parent: domain.RunStateQueued, Waiting: 1, Total: 1}, f.read(t, parent.ID))
	})

	t.Run("SDK-092 a repair pass does not queue a run that moved on since it was listed", func(t *testing.T) {
		parent := f.newParent(t)
		_, err := f.db.Pool.Exec(ctx, `UPDATE runs SET started_at = now() WHERE id = $1`, parent.ID)
		require.NoError(t, err)
		f.mustWaitForEvent(t, parent.ID)
		receivedAt := time.Now().Add(-time.Minute)
		require.NoError(t, f.q.UpdateEventTriggerStatusFrom(ctx, wait(t, parent.ID).ID, domain.EventTriggerStatusWaiting,
			domain.EventTriggerStatusReceived, nil, &receivedAt, ""))

		reapOnce(movesOnAfterList{Queries: f.q, moveOn: func() {
			require.NoError(t, f.q.UpdateRunStatus(ctx, parent.ID, domain.RunStateWaiting, domain.RunStateQueued, nil))
			f.restart(t, parent.ID)
			require.NoError(t, f.q.UpdateRunStatus(ctx, parent.ID, domain.RunStateRunning, domain.RunStateWaiting, nil))
		}})

		assert.Equal(t, domain.RunStateWaiting, f.read(t, parent.ID).Parent)
	})

	// A send that held the wait while it waited for the run would deadlock a writer that
	// holds the run and closes its waits, as a finished child and a timeout do.
	t.Run("SDK-092 a sent event takes the run before its wait", func(t *testing.T) {
		parent := f.newParent(t)
		f.mustWaitForEvent(t, parent.ID)
		trigger := wait(t, parent.ID)
		holder, err := f.db.Pool.Begin(ctx)
		require.NoError(t, err)
		defer func() { _ = holder.Rollback(ctx) }()
		_, err = holder.Exec(ctx, `SELECT 1 FROM runs WHERE id = $1 FOR NO KEY UPDATE`, parent.ID)
		require.NoError(t, err)

		var sendErr error
		var wg conc.WaitGroup
		wg.Go(func() {
			sendErr = f.q.ReceiveEventAndRequeueRun(ctx, testutil.AccessProjectScope(trigger.ProjectID), trigger.ID, json.RawMessage(`{}`), time.Now(), parent.ID)
		})
		require.Eventually(t, func() bool {
			var blocked bool
			err := f.db.Pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM pg_stat_activity
				WHERE datname = current_database() AND wait_event_type = 'Lock')`).Scan(&blocked)
			return err == nil && blocked
		}, 5*time.Second, 10*time.Millisecond)

		_, err = holder.Exec(ctx, `SELECT 1 FROM event_triggers WHERE id = $1 FOR UPDATE NOWAIT`, trigger.ID)
		assert.NoError(t, err, "the send holds the wait while it waits for the run")
		require.NoError(t, holder.Rollback(ctx))
		wg.Wait()

		require.NoError(t, sendErr)
		assert.Equal(t, domain.RunStateQueued, f.read(t, parent.ID).Parent)
	})

	// A run held on its job's dependencies has never started. A run that started and waits
	// for an event is not held on them, so a finished dependency must leave it alone.
	t.Run("SDK-092 a finished dependency does not resume a run that waits for an event", func(t *testing.T) {
		upstream := testutil.MustCreateJob(t, ctx, f.q, &testutil.JobOpts{ProjectID: &f.job.ProjectID})
		require.NoError(t, f.q.CreateJobDependency(ctx, &domain.JobDependency{JobID: f.job.ID, DependsOnJobID: upstream.ID}))
		waiting := f.newParent(t)
		_, err := f.db.Pool.Exec(ctx, `UPDATE runs SET started_at = now() WHERE id = $1`, waiting.ID)
		require.NoError(t, err)
		f.mustWaitForEvent(t, waiting.ID)
		held, completed := domain.RunStateWaiting, domain.RunStateCompleted
		heldRun := testutil.MustCreateRun(t, ctx, f.q, f.job, &testutil.RunOpts{Status: &held})
		done := testutil.MustCreateRun(t, ctx, f.q, upstream, &testutil.RunOpts{Status: &completed})

		require.NoError(t, workflow.NewStepCallback(f.q, nil, nil).OnJobRunTerminal(ctx, done))

		assert.Equal(t, domain.RunStateQueued, f.read(t, heldRun.ID).Parent, "the held run")
		assert.Equal(t, awaitedWrites{Parent: domain.RunStateWaiting, Waiting: 1, Total: 1}, f.read(t, waiting.ID))
	})
}

// TestIntegration_StepWaitSend pins that an event and the workflow step it completes commit
// together, under the lock of the workflow run.
func TestIntegration_StepWaitSend(t *testing.T) {
	ctx := context.Background()
	f := newSpawnFixture(t, "")
	untouched := stepWaitState{Wait: domain.EventTriggerStatusWaiting, Step: domain.StepWaiting}

	t.Run("WFL-074 a send by prefix completes the waiting step with the payload", func(t *testing.T) {
		wait := f.newStepWait(t, domain.WfStatusRunning)

		w := f.sendByPrefix(t, wait.eventKey, `{"payload":{"paid":true}}`)

		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		assert.Contains(t, w.Body.String(), `"resolved":1`)
		got := f.readStepWait(t, wait)
		assert.JSONEq(t, `{"paid":true}`, got.Output)
		got.Output = ""
		assert.Equal(t, stepWaitState{Wait: domain.EventTriggerStatusReceived, Step: domain.StepCompleted}, got)
	})

	t.Run("WFL-074 a send by prefix keeps the wait when its step cannot be completed", func(t *testing.T) {
		wait := f.newStepWait(t, domain.WfStatusRunning)
		_, err := f.db.Pool.Exec(ctx, `
			CREATE FUNCTION refuse_completion() RETURNS trigger LANGUAGE plpgsql AS
			$$ BEGIN RAISE EXCEPTION 'completion refused'; END $$;
			CREATE TRIGGER refuse_completion BEFORE UPDATE ON workflow_step_runs
			FOR EACH ROW WHEN (NEW.status = 'completed') EXECUTE FUNCTION refuse_completion()`)
		require.NoError(t, err)
		t.Cleanup(func() {
			_, err := f.db.Pool.Exec(ctx,
				`DROP TRIGGER refuse_completion ON workflow_step_runs; DROP FUNCTION refuse_completion()`)
			require.NoError(t, err)
		})

		w := f.sendByPrefix(t, wait.eventKey, `{"payload":{}}`)

		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		assert.Contains(t, w.Body.String(), `"resolved":0`)
		assert.Equal(t, untouched, f.readStepWait(t, wait))
	})

	t.Run("WFL-074 a send does not receive the wait of a canceled workflow", func(t *testing.T) {
		wait := f.newStepWait(t, domain.WfStatusCanceled)

		byPrefix := f.sendByPrefix(t, wait.eventKey, `{"payload":{}}`)
		single := f.send(t, wait.eventKey, `{"payload":{}}`)

		require.Equal(t, http.StatusOK, byPrefix.Code, byPrefix.Body.String())
		assert.Contains(t, byPrefix.Body.String(), `"resolved":0`)
		assert.Equal(t, http.StatusConflict, single.Code, single.Body.String())
		assert.Equal(t, untouched, f.readStepWait(t, wait))
	})

	// An approval step opens a wait too. Approving takes a permission and an approver identity
	// that sending an event does not, so a send must not pass the step.
	t.Run("APPR-020 a send does not complete a step that awaits an approval", func(t *testing.T) {
		wait := f.newStepWait(t, domain.WfStatusRunning)
		require.NoError(t, f.q.CreateWorkflowStepApproval(ctx, &domain.WorkflowStepApproval{
			ID:                uuid.Must(uuid.NewV7()).String(),
			WorkflowRunID:     wait.workflowRunID,
			WorkflowStepRunID: wait.stepRunID,
			Approvers:         []string{"user:approver"},
			Status:            domain.ApprovalStatusPending,
			RequestedAt:       time.Now(),
		}))

		single := f.send(t, wait.eventKey, `{"payload":{}}`)
		byPrefix := f.sendByPrefix(t, wait.eventKey, `{"payload":{}}`)

		assert.Equal(t, http.StatusConflict, single.Code, single.Body.String())
		assert.Contains(t, byPrefix.Body.String(), `"resolved":0`)
		assert.Equal(t, untouched, f.readStepWait(t, wait))
	})

	// A step approved before it started, as a cost gate is, then waits like any other.
	t.Run("APPR-020 a send completes a step whose approval was granted", func(t *testing.T) {
		wait := f.newStepWait(t, domain.WfStatusRunning)
		require.NoError(t, f.q.CreateWorkflowStepApproval(ctx, &domain.WorkflowStepApproval{
			ID:                uuid.Must(uuid.NewV7()).String(),
			WorkflowRunID:     wait.workflowRunID,
			WorkflowStepRunID: wait.stepRunID,
			Approvers:         []string{"user:approver"},
			Status:            domain.ApprovalStatusApproved,
			RequestedAt:       time.Now(),
		}))

		single := f.send(t, wait.eventKey, `{"payload":{}}`)

		require.Equal(t, http.StatusOK, single.Code, single.Body.String())
		assert.Equal(t, domain.StepCompleted, f.readStepWait(t, wait).Step)
	})

	// The paths that advance a workflow hold its run while they write its steps and waits.
	t.Run("WFL-074 a send takes the workflow run before the wait", func(t *testing.T) {
		wait := f.newStepWait(t, domain.WfStatusRunning)
		holder, err := f.db.Pool.Begin(ctx)
		require.NoError(t, err)
		defer func() { _ = holder.Rollback(ctx) }()
		_, err = holder.Exec(ctx, `SELECT 1 FROM workflow_runs WHERE id = $1 FOR NO KEY UPDATE`, wait.workflowRunID)
		require.NoError(t, err)

		var wg conc.WaitGroup
		var sent *httptest.ResponseRecorder
		wg.Go(func() { sent = f.sendByPrefix(t, wait.eventKey, `{"payload":{}}`) })
		defer wg.Wait()
		defer func() { _ = holder.Rollback(ctx) }()
		require.Eventually(t, func() bool {
			var blocked bool
			err := f.db.Pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM pg_stat_activity
				WHERE datname = current_database() AND wait_event_type = 'Lock')`).Scan(&blocked)
			return err == nil && blocked
		}, 5*time.Second, 10*time.Millisecond, "the send does not lock the workflow run")

		_, err = holder.Exec(ctx, `SELECT 1 FROM event_triggers WHERE workflow_step_run_id = $1 FOR UPDATE NOWAIT`, wait.stepRunID)
		assert.NoError(t, err, "the send holds the wait while it waits for the workflow run")
		require.NoError(t, holder.Rollback(ctx))
		wg.Wait()

		require.Equal(t, http.StatusOK, sent.Code, sent.Body.String())
		assert.Equal(t, domain.StepCompleted, f.readStepWait(t, wait).Step)
	})
}
