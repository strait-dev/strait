//go:build integration

package rest

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/pipelines"
	"strait/internal/publicid/publicidtest"
	"strait/internal/store"
	"strait/internal/testutil"
	"strait/internal/testutil/tasks"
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

// stepWait is a pipeline step that waits for an event, as the engine leaves it.
type stepWait struct {
	pipelineRunID, stepRunID, eventKey string
}

// stepWaitState is what a send has left on a step wait.
type stepWaitState struct {
	Wait   string
	Step   domain.StepRunStatus
	Output string
}

func (f *spawnFixture) newStepWait(t *testing.T, pipelineStatus domain.PipelineRunStatus) stepWait {
	t.Helper()
	ctx := context.Background()
	pipeline := testutil.MustCreatePipeline(t, ctx, f.q, &testutil.PipelineOpts{ProjectID: &f.job.ProjectID})
	step := testutil.MustCreatePipelineStep(t, ctx, f.q, pipeline.ID, &testutil.PipelineStepOpts{JobID: &f.job.ID})
	run := testutil.MustCreatePipelineRun(t, ctx, f.q, pipeline.ID,
		&testutil.PipelineRunOpts{ProjectID: &f.job.ProjectID, Status: &pipelineStatus})
	waiting := domain.StepWaiting
	stepRun := testutil.MustCreatePipelineStepRun(t, ctx, f.q, run.ID, step.ID, &testutil.PipelineStepRunOpts{Status: &waiting})
	got := stepWait{pipelineRunID: run.ID, stepRunID: stepRun.ID, eventKey: "step:" + stepRun.ID}
	require.NoError(t, f.q.CreateEventTrigger(ctx, &domain.EventTrigger{
		ID:                uuid.Must(uuid.NewV7()).String(),
		EventKey:          got.eventKey,
		ProjectID:         f.job.ProjectID,
		SourceType:        domain.EventSourcePipelineStep,
		PipelineRunID:     run.ID,
		PipelineStepRunID: stepRun.ID,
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
		FROM run_waits t JOIN pipeline_step_runs s ON s.id = t.pipeline_step_run_id
		WHERE s.id = $1`, w.stepRunID).Scan(&got.Wait, &got.Step, &got.Output))
	return got
}

// withKey is the JSON object body with one more field, which says what the event is sent to.
func withKey(field, value, body string) string {
	inner := strings.TrimPrefix(body, "{")
	if inner != "}" {
		inner = "," + inner
	}
	return `{"` + field + `":"` + value + `"` + inner
}

func (f *spawnFixture) send(t *testing.T, eventKey, body string) *httptest.ResponseRecorder {
	t.Helper()
	w := httptest.NewRecorder()
	publicidtest.Customer(f.srv).ServeHTTP(w, authedProjectRequest(http.MethodPost, "/v2/events", withKey("key", eventKey, body), f.job.ProjectID))
	return w
}

func (f *spawnFixture) sendByPrefix(t *testing.T, prefix, body string) *httptest.ResponseRecorder {
	t.Helper()
	w := httptest.NewRecorder()
	publicidtest.Customer(f.srv).ServeHTTP(w, authedProjectRequest(http.MethodPost, "/v2/events", withKey("key_prefix", prefix, body), f.job.ProjectID))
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

	t.Run("EVT-296 SDK-092 a send by prefix resumes the waiting run with the payload", func(t *testing.T) {
		parent := f.newParent(t)
		f.mustWaitForEvent(t, parent.ID)

		w := f.sendByPrefix(t, "order:"+parent.ID, `{"payload":{"paid":true}}`)

		require.Equal(t, http.StatusCreated, w.Code, w.Body.String())
		assert.Contains(t, w.Body.String(), `"sent":1`)
		f.deliver(t)
		assert.Equal(t, awaitedWrites{Parent: domain.RunStateQueued, Total: 1}, f.read(t, parent.ID))
		var payload string
		require.NoError(t, f.db.Pool.QueryRow(ctx,
			`SELECT state::text FROM run_checkpoints WHERE run_id = $1 AND source = 'event_trigger'`, parent.ID).Scan(&payload))
		assert.JSONEq(t, `{"paid":true}`, payload)
		assert.NotEmpty(t, wait(t, parent.ID).SentBy)
	})

	t.Run("EVT-296 a send by key resumes the waiting run with the payload", func(t *testing.T) {
		parent := f.newParent(t)
		f.mustWaitForEvent(t, parent.ID)

		w := f.send(t, "order:"+parent.ID, `{"payload":{"paid":true}}`)

		require.Equal(t, http.StatusCreated, w.Code, w.Body.String())
		f.deliver(t)
		assert.Equal(t, awaitedWrites{Parent: domain.RunStateQueued, Total: 1}, f.read(t, parent.ID))
		var payload string
		require.NoError(t, f.db.Pool.QueryRow(ctx,
			`SELECT state::text FROM run_checkpoints WHERE run_id = $1 AND source = 'event_trigger'`, parent.ID).Scan(&payload))
		assert.JSONEq(t, `{"paid":true}`, payload)
	})

	t.Run("SDK-092 a run that is not waiting keeps its wait and does not move", func(t *testing.T) {
		parent := f.newParent(t)
		f.mustWaitForEvent(t, parent.ID)
		require.NoError(t, f.q.UpdateRunStatus(ctx, parent.ID, domain.RunStateWaiting, domain.RunStateQueued, nil))

		require.Equal(t, http.StatusCreated, f.send(t, "order:"+parent.ID, `{"payload":{}}`).Code)
		f.deliver(t)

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

	// A delivery that held the wait while it waited for the run would deadlock a writer that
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

		require.Equal(t, http.StatusCreated, f.send(t, "order:"+parent.ID, `{}`).Code)
		var deliverErr error
		wg := tasks.New(t)
		wg.Go(func() { deliverErr = f.fireTimers(t) })
		require.Eventually(t, func() bool {
			var blocked bool
			err := f.db.Pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM pg_stat_activity
				WHERE datname = current_database() AND wait_event_type = 'Lock')`).Scan(&blocked)
			return err == nil && blocked
		}, 5*time.Second, 10*time.Millisecond)

		_, err = holder.Exec(ctx, `SELECT 1 FROM run_waits WHERE id = $1 FOR UPDATE NOWAIT`, trigger.ID)
		assert.NoError(t, err, "the delivery holds the wait while it waits for the run")
		require.NoError(t, holder.Rollback(ctx))
		wg.Wait()

		require.NoError(t, deliverErr)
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

		require.NoError(t, pipelines.NewStepCallback(f.q, nil, nil).OnJobRunTerminal(ctx, done))

		assert.Equal(t, domain.RunStateQueued, f.read(t, heldRun.ID).Parent, "the held run")
		assert.Equal(t, awaitedWrites{Parent: domain.RunStateWaiting, Waiting: 1, Total: 1}, f.read(t, waiting.ID))
	})
}

// TestIntegration_StepWaitSend pins that an event and the pipeline step it completes commit
// together, under the lock of the pipeline run.
func TestIntegration_StepWaitSend(t *testing.T) {
	ctx := context.Background()
	f := newSpawnFixture(t, "")
	untouched := stepWaitState{Wait: domain.EventTriggerStatusWaiting, Step: domain.StepWaiting}

	t.Run("EVT-296 WFL-074 a send by prefix completes the waiting step with the payload", func(t *testing.T) {
		wait := f.newStepWait(t, domain.WfStatusRunning)

		w := f.sendByPrefix(t, wait.eventKey, `{"payload":{"paid":true}}`)

		require.Equal(t, http.StatusCreated, w.Code, w.Body.String())
		assert.Contains(t, w.Body.String(), `"sent":1`)
		f.deliver(t)
		got := f.readStepWait(t, wait)
		assert.JSONEq(t, `{"paid":true}`, got.Output)
		got.Output = ""
		assert.Equal(t, stepWaitState{Wait: domain.EventTriggerStatusReceived, Step: domain.StepCompleted}, got)
	})

	t.Run("EVT-296 a send by key completes the waiting step with the payload", func(t *testing.T) {
		wait := f.newStepWait(t, domain.WfStatusRunning)

		w := f.send(t, wait.eventKey, `{"payload":{"paid":true}}`)

		require.Equal(t, http.StatusCreated, w.Code, w.Body.String())
		f.deliver(t)
		got := f.readStepWait(t, wait)
		assert.JSONEq(t, `{"paid":true}`, got.Output)
		got.Output = ""
		assert.Equal(t, stepWaitState{Wait: domain.EventTriggerStatusReceived, Step: domain.StepCompleted}, got)
	})

	t.Run("WFL-074 a send does not receive the wait of a canceled pipeline", func(t *testing.T) {
		wait := f.newStepWait(t, domain.WfStatusCanceled)

		require.Equal(t, http.StatusCreated, f.sendByPrefix(t, wait.eventKey, `{"payload":{}}`).Code)
		require.Equal(t, http.StatusCreated, f.send(t, wait.eventKey, `{"payload":{}}`).Code)
		f.deliver(t)

		assert.Equal(t, untouched, f.readStepWait(t, wait))
	})

	// The paths that advance a pipeline hold its run while they write its steps and waits.
	t.Run("WFL-074 a delivery takes the pipeline run before the wait", func(t *testing.T) {
		wait := f.newStepWait(t, domain.WfStatusRunning)
		holder, err := f.db.Pool.Begin(ctx)
		require.NoError(t, err)
		defer func() { _ = holder.Rollback(ctx) }()
		_, err = holder.Exec(ctx, `SELECT 1 FROM runs WHERE id = $1 FOR NO KEY UPDATE`, wait.pipelineRunID)
		require.NoError(t, err)

		require.Equal(t, http.StatusCreated, f.sendByPrefix(t, wait.eventKey, `{"payload":{}}`).Code)
		wg := tasks.New(t)
		var deliverErr error
		wg.Go(func() { deliverErr = f.fireTimers(t) })
		defer wg.Wait()
		defer func() { _ = holder.Rollback(ctx) }()
		require.Eventually(t, func() bool {
			var blocked bool
			err := f.db.Pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM pg_stat_activity
				WHERE datname = current_database() AND wait_event_type = 'Lock')`).Scan(&blocked)
			return err == nil && blocked
		}, 5*time.Second, 10*time.Millisecond, "the delivery does not lock the pipeline run")

		_, err = holder.Exec(ctx, `SELECT 1 FROM run_waits WHERE pipeline_step_run_id = $1 FOR UPDATE NOWAIT`, wait.stepRunID)
		assert.NoError(t, err, "the delivery holds the wait while it waits for the pipeline run")
		require.NoError(t, holder.Rollback(ctx))
		wg.Wait()

		require.NoError(t, deliverErr)
		assert.Equal(t, domain.StepCompleted, f.readStepWait(t, wait).Step)
	})
}
