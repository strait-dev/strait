//go:build integration

package store_test

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil/tracelog/wftrace"
)

// lifecycleRun is a workflow run that a test drives by hand: the rows of the registration are written directly, and
// a claim is the move a queue would make.
type lifecycleRun struct {
	id, project string
	claim       int64
}

func (r lifecycleRun) scope(t *testing.T) store.ProjectScope {
	t.Helper()
	scope, err := store.NewProjectScope(r.project)
	require.NoError(t, err)
	return scope
}

// mustLifecycleRun writes a workflow, its version and one queued run of it, with its parent when parent is set.
func mustLifecycleRun(t *testing.T, ctx context.Context, project, parent string) lifecycleRun {
	t.Helper()
	workflowID, versionID, runID := newID(), newID(), newID()
	_, err := testDB.Pool.Exec(ctx, `INSERT INTO workflows (id, project_id, slug) VALUES ($1, $2, $3)`,
		workflowID, project, "wf-"+workflowID)
	require.NoError(t, err)
	_, err = testDB.Pool.Exec(ctx, `
		INSERT INTO workflow_versions (id, project_id, workflow_id, code_version, definition_hash, name, max_attempts,
			dispatch_mode, queue_name, protocol_version)
		VALUES ($1, $2, $3, 'v1', decode(repeat('ab', 32), 'hex'), 'wf', 3, 'worker', 'default', '1.0')`,
		versionID, project, workflowID)
	require.NoError(t, err)
	_, err = testDB.Pool.Exec(ctx, `
		INSERT INTO runs (id, project_id, kind, definition_id, version_id, state, attempt, max_attempts, queue_name,
			dispatch_mode, payload, idempotency_key, triggered_by, parent_run_id)
		VALUES ($1::uuid, $2, 'workflow', $3, $4, 'queued', 1, 3, 'default', 'worker', '{"order":1}', 'idem-' || $1::uuid::text,
			'manual', NULLIF($5, '')::uuid)`,
		runID, project, workflowID, versionID, parent)
	require.NoError(t, err)
	return lifecycleRun{id: runID, project: project}
}

// mustClaimLifecycleRun makes the run running on a new claim, with its attempt open for an hour of lease.
func mustClaimLifecycleRun(t *testing.T, ctx context.Context, run *lifecycleRun) {
	t.Helper()
	require.NoError(t, testDB.Pool.QueryRow(ctx, `
		UPDATE runs SET state = 'running', ready_generation = ready_generation + 1, started_at = now()
		WHERE id = $1 RETURNING ready_generation`, run.id).Scan(&run.claim))
	_, err := testDB.Pool.Exec(ctx, `
		INSERT INTO run_attempts (run_id, project_id, attempt_number, claim_generation, lease_duration, heartbeat_at)
		VALUES ($1, $2, 1, $3, interval '1 hour', now())
		ON CONFLICT (run_id, attempt_number) DO UPDATE SET claim_generation = EXCLUDED.claim_generation,
			outcome = NULL, finished_at = NULL, heartbeat_at = now(), pause_requested = false`,
		run.id, run.project, run.claim)
	require.NoError(t, err)
}

// saveLifecycleStep saves one step of the run on its claim and returns the answer.
func saveLifecycleStep(t *testing.T, ctx context.Context, q *store.Queries, run lifecycleRun, step store.WorkflowStepWrite) store.WorkflowSaveAnswer {
	t.Helper()
	if step.Key == uuid.Nil {
		step.Key = uuid.New()
	}
	if step.Attempt == 0 {
		step.Attempt = 1
	}
	answers, err := q.SaveWorkflowSteps(ctx, []store.WorkflowSave{{
		RunID: run.id, ProjectID: run.project, Attempt: 1, Claim: run.claim, Met: -1, MaxSteps: 1000,
		Steps: []store.WorkflowStepWrite{step},
	}})
	require.NoError(t, err)
	require.Len(t, answers, 1)
	return answers[0]
}

// endLifecycleCall ends the call of the run's claim with the move to.
func endLifecycleCall(t *testing.T, ctx context.Context, q *store.Queries, run lifecycleRun, move store.WorkflowCallMove) store.WorkflowCallMove {
	t.Helper()
	got, err := q.EndWorkflowCall(ctx, run.scope(t), store.WorkflowCallEnd{RunID: run.id, Attempt: 1, Claim: run.claim},
		func(store.WorkflowCallState) store.WorkflowCallMove { return move })
	require.NoError(t, err)
	return got
}

func lifecycleState(t *testing.T, ctx context.Context, runID string) domain.RunStateName {
	t.Helper()
	var state string
	require.NoError(t, testDB.Pool.QueryRow(ctx, `SELECT state FROM runs WHERE id = $1`, runID).Scan(&state))
	return domain.RunStateName(state)
}

func TestConform_WorkflowPauseWhileStepInFlightSavesTheStep(t *testing.T) { // WFL-099
	ctx := context.Background()
	mustClean(t, ctx)
	q := mustStore(t)
	run := mustLifecycleRun(t, ctx, newID(), "")
	rec := callTrace(t)
	mustClaimLifecycleRun(t, ctx, &run)
	rec.do("Claim", nil, claimed(1)...)

	control, err := q.PauseWorkflowRun(ctx, run.scope(t), run.id)
	require.NoError(t, err)
	rec.do("Pause", nil, wftrace.Run("paused"))
	assert.Equal(t, domain.RunStateRunning, control.To, "a running run stays running until its call ends")
	assert.True(t, control.PauseRequested)
	assert.Equal(t, domain.RunStateRunning, lifecycleState(t, ctx, run.id))

	// The step in flight ends after the pause and is still saved, and the reply tells the call to stop.
	answer := saveLifecycleStep(t, ctx, q, run, store.WorkflowStepWrite{Name: "charge", Type: "run", State: "completed"})
	rec.do("Save", []any{1}, wftrace.Step("1", 1))
	assert.Equal(t, store.WorkflowSaved, answer.Verdict)
	assert.True(t, answer.Pause)

	// The call ends and only then is the run paused; no next call goes out while it is paused.
	endLifecycleCall(t, ctx, q, run, store.WorkflowCallMove{To: domain.RunStatePaused})
	rec.do("YieldPaused", []any{1}, wftrace.Set("open", false))
	assert.Equal(t, domain.RunStatePaused, lifecycleState(t, ctx, run.id))
	late := saveLifecycleStep(t, ctx, q, run, store.WorkflowStepWrite{Name: "ship", Type: "run", State: "completed"})
	assert.Equal(t, store.WorkflowClaimLost, late.Verdict, "a save of the paused call is refused")
	rec.see()

	again, err := q.PauseWorkflowRun(ctx, run.scope(t), run.id)
	require.NoError(t, err)
	assert.False(t, again.Changed, "a second pause changes nothing")
	rec.see()
	rec.conform()
}

func TestConform_WorkflowResumeOfAPausedRun(t *testing.T) { // WFL-100
	ctx := context.Background()
	q := mustStore(t)

	t.Run("paused while queued goes back to the queue with its ready event", func(t *testing.T) {
		mustClean(t, ctx)
		run := mustLifecycleRun(t, ctx, newID(), "")
		rec := callTrace(t)
		paused, err := q.PauseWorkflowRun(ctx, run.scope(t), run.id)
		require.NoError(t, err)
		require.Equal(t, domain.RunStatePaused, paused.To)
		rec.do("Pause", nil, wftrace.Run("paused"))

		var announced []*domain.JobRun
		control, err := q.ResumeWorkflowRun(ctx, run.scope(t), run.id, store.WorkflowAnnounceFunc(func(_ context.Context, _ store.DBTX, runs []*domain.JobRun) error {
			announced = runs
			return nil
		}))
		require.NoError(t, err)
		assert.Equal(t, domain.RunStateQueued, control.To)
		require.Len(t, announced, 1)
		assert.Equal(t, run.id, announced[0].ID)
		assert.Equal(t, domain.RunStateQueued, lifecycleState(t, ctx, run.id))
		rec.do("Resume", nil, wftrace.Run("queued"))
		rec.conform()
	})

	t.Run("a route not set up rolls the resume back, and it runs again once the route is", func(t *testing.T) {
		mustClean(t, ctx)
		run := mustLifecycleRun(t, ctx, newID(), "")
		_, err := q.PauseWorkflowRun(ctx, run.scope(t), run.id)
		require.NoError(t, err)

		announcer := &coldRouteAnnouncer{}
		control, err := q.ResumeWorkflowRun(ctx, run.scope(t), run.id, announcer)
		require.NoError(t, err)
		assert.Equal(t, domain.RunStateQueued, control.To)
		assert.Equal(t, 2, announcer.passes, "the first pass found the route cold and rolled back")
		assert.Equal(t, []string{"http"}, announcer.prepared, "the route is set up between the passes")
		require.Len(t, announcer.announced, 1)
		assert.Equal(t, run.id, announcer.announced[0].ID)
		assert.Equal(t, domain.RunStateQueued, lifecycleState(t, ctx, run.id))
	})

	t.Run("paused while waiting goes back to its wait", func(t *testing.T) {
		mustClean(t, ctx)
		run := mustLifecycleRun(t, ctx, newID(), "")
		rec := callTrace(t)
		sleepingCall(t, ctx, q, &run, rec, uuid.New())
		_, err := q.PauseWorkflowRun(ctx, run.scope(t), run.id)
		require.NoError(t, err)
		rec.do("Pause", nil, wftrace.Run("paused"))

		control, err := q.ResumeWorkflowRun(ctx, run.scope(t), run.id, nil)
		require.NoError(t, err)
		assert.Equal(t, domain.RunStateWaiting, control.To)
		rec.do("Resume", nil, wftrace.Run("waiting"))
		rec.conform()
	})

	t.Run("a wait that resolved while paused queues the run", func(t *testing.T) {
		mustClean(t, ctx)
		run := mustLifecycleRun(t, ctx, newID(), "")
		rec := callTrace(t)
		key := uuid.New()
		sleepingCall(t, ctx, q, &run, rec, key)
		_, err := q.PauseWorkflowRun(ctx, run.scope(t), run.id)
		require.NoError(t, err)
		rec.do("Pause", nil, wftrace.Run("paused"))
		resolved, err := q.ResolveWorkflowSteps(ctx, run.id, []store.WorkflowStepResolution{{Key: key, State: "completed"}})
		require.NoError(t, err)
		require.Equal(t, 1, resolved)
		// The model writes the row of the wait as the claim after the last one it allows.
		rec.do("Event", nil, wftrace.Set("wait", "resolved"), wftrace.Step("2", 6))

		control, err := q.ResumeWorkflowRun(ctx, run.scope(t), run.id, nil)
		require.NoError(t, err)
		assert.Equal(t, domain.RunStateQueued, control.To, "a lost wake would leave the run asleep for good")
		rec.do("Resume", nil, wftrace.Run("queued"))
		rec.conform()
	})

	t.Run("a pause request that the call has not met yet is taken back", func(t *testing.T) {
		mustClean(t, ctx)
		run := mustLifecycleRun(t, ctx, newID(), "")
		rec := callTrace(t)
		mustClaimLifecycleRun(t, ctx, &run)
		rec.do("Claim", nil, claimed(1)...)
		_, err := q.PauseWorkflowRun(ctx, run.scope(t), run.id)
		require.NoError(t, err)
		rec.do("Pause", nil, wftrace.Run("paused"))

		control, err := q.ResumeWorkflowRun(ctx, run.scope(t), run.id, nil)
		require.NoError(t, err)
		assert.Equal(t, domain.RunStateRunning, control.To)
		assert.False(t, control.PauseRequested)
		rec.do("Resume", nil, wftrace.Run("running"))
		answer := saveLifecycleStep(t, ctx, q, run, store.WorkflowStepWrite{Name: "charge", Type: "run", State: "completed"})
		assert.False(t, answer.Pause, "the call goes on")
		rec.do("Save", []any{1}, wftrace.Step("1", 1))
		rec.conform()
	})

	t.Run("a run that is not paused is refused", func(t *testing.T) {
		mustClean(t, ctx)
		run := mustLifecycleRun(t, ctx, newID(), "")
		rec := callTrace(t)
		_, err := q.ResumeWorkflowRun(ctx, run.scope(t), run.id, nil)
		require.ErrorIs(t, err, store.ErrWorkflowRunNotPaused)
		assert.Equal(t, domain.RunStateQueued, lifecycleState(t, ctx, run.id))
		rec.see()
		rec.conform()
	})
}

func TestConform_WorkflowCancelWhileStepInFlight(t *testing.T) { // WFL-101
	ctx := context.Background()
	mustClean(t, ctx)
	q := mustStore(t)
	run := mustLifecycleRun(t, ctx, newID(), "")
	rec := deadlineTrace(t, false)
	mustClaimLifecycleRun(t, ctx, &run)
	rec.do("Claim", nil, wftrace.Run("running"), wftrace.Set("open", true))

	control, err := q.CancelWorkflowRun(ctx, run.scope(t), run.id, "stop it", time.Now())
	require.NoError(t, err)
	assert.Equal(t, domain.RunStateRunning, control.From)
	assert.Equal(t, domain.RunStateCanceled, lifecycleState(t, ctx, run.id), "canceled at once")
	rec.do("Write", []any{"cancel"}, wftrace.Run("canceled"), wftrace.Set("open", false))

	var outcome *string
	require.NoError(t, testDB.Pool.QueryRow(ctx, `SELECT outcome FROM run_attempts WHERE run_id = $1`, run.id).Scan(&outcome))
	require.NotNil(t, outcome, "the end closes the attempt in its transaction")

	late := saveLifecycleStep(t, ctx, q, run, store.WorkflowStepWrite{Name: "charge", Type: "run", State: "completed"})
	assert.Equal(t, store.WorkflowRunEnded, late.Verdict, "the late result is refused and the call hears run_ended")
	var steps int
	require.NoError(t, testDB.Pool.QueryRow(ctx, `SELECT count(*) FROM workflow_run_steps WHERE run_id = $1`, run.id).Scan(&steps))
	assert.Zero(t, steps)
	rec.see()
	rec.conform()
}

func TestConform_WorkflowControlsOfAnEndedRun(t *testing.T) { // WFL-102
	ctx := context.Background()
	mustClean(t, ctx)
	q := mustStore(t)
	run := mustLifecycleRun(t, ctx, newID(), "")
	rec := deadlineTrace(t, false)
	mustClaimLifecycleRun(t, ctx, &run)
	rec.do("Claim", nil, wftrace.Run("running"), wftrace.Set("open", true))
	saveLifecycleStep(t, ctx, q, run, store.WorkflowStepWrite{Name: "charge", Type: "run", State: "completed"})
	rec.do("Save", nil, wftrace.Set("saves", 1))
	endLifecycleCall(t, ctx, q, run, store.WorkflowCallMove{To: domain.RunStateCompleted})
	rec.do("Complete", nil, wftrace.Run("completed"), wftrace.Set("open", false))

	_, err := q.CancelWorkflowRun(ctx, run.scope(t), run.id, "late", time.Now())
	require.ErrorIs(t, err, store.ErrWorkflowRunFinal)
	_, err = q.PauseWorkflowRun(ctx, run.scope(t), run.id)
	require.ErrorIs(t, err, store.ErrWorkflowRunFinal)
	_, err = q.ResumeWorkflowRun(ctx, run.scope(t), run.id, nil)
	require.ErrorIs(t, err, store.ErrWorkflowRunFinal)
	assert.Equal(t, domain.RunStateCompleted, lifecycleState(t, ctx, run.id))
	rec.see()
	rec.conform()

	canceled := mustLifecycleRun(t, ctx, run.project, "")
	second := deadlineTrace(t, false)
	_, err = q.CancelWorkflowRun(ctx, canceled.scope(t), canceled.id, "", time.Now())
	require.NoError(t, err)
	second.do("Write", []any{"cancel"}, wftrace.Run("canceled"))
	again, err := q.CancelWorkflowRun(ctx, canceled.scope(t), canceled.id, "", time.Now())
	require.NoError(t, err, "a cancel of a canceled run answers it unchanged")
	assert.False(t, again.Changed)
	second.see()
	second.conform()
}

func TestConform_WorkflowControlsOfAnotherProject(t *testing.T) { // WFL-105
	ctx := context.Background()
	mustClean(t, ctx)
	q := mustStore(t)
	run := mustLifecycleRun(t, ctx, newID(), "")
	rec := callTrace(t)
	mustClaimLifecycleRun(t, ctx, &run)
	rec.do("Claim", nil, claimed(1)...)
	other, err := store.NewProjectScope(newID())
	require.NoError(t, err)

	_, err = q.PauseWorkflowRun(ctx, other, run.id)
	require.ErrorIs(t, err, store.ErrRunNotFound)
	_, err = q.ResumeWorkflowRun(ctx, other, run.id, nil)
	require.ErrorIs(t, err, store.ErrRunNotFound)
	_, err = q.CancelWorkflowRun(ctx, other, run.id, "", time.Now())
	require.ErrorIs(t, err, store.ErrRunNotFound)

	assert.Equal(t, domain.RunStateRunning, lifecycleState(t, ctx, run.id))
	rec.see()
	answer := saveLifecycleStep(t, ctx, q, run, store.WorkflowStepWrite{Name: "charge", Type: "run", State: "completed"})
	assert.False(t, answer.Pause, "no pause was asked for")
	rec.do("Save", []any{1}, wftrace.Step("1", 1))
	rec.conform()
}

func TestConform_WorkflowRunTimeoutDuringAStep(t *testing.T) { // WFL-103, WFL-161
	ctx := context.Background()
	q := mustStore(t)

	for _, from := range []domain.RunStateName{domain.RunStateRunning, domain.RunStateWaiting} {
		t.Run(string(from), func(t *testing.T) {
			mustClean(t, ctx)
			run := mustLifecycleRun(t, ctx, newID(), "")
			rec := deadlineTrace(t, false)
			mustClaimLifecycleRun(t, ctx, &run)
			rec.do("Claim", nil, wftrace.Run("running"), wftrace.Set("open", true))
			if from == domain.RunStateWaiting {
				saveLifecycleStep(t, ctx, q, run, store.WorkflowStepWrite{Name: "nap", Type: "sleep", State: "waiting"})
				rec.do("Save", nil, wftrace.Set("saves", 1))
				endLifecycleCall(t, ctx, q, run, store.WorkflowCallMove{To: domain.RunStateWaiting})
				rec.do("Suspend", nil, wftrace.Run("waiting"), wftrace.Set("open", false))
			}
			require.NoError(t, q.UpdateRunStatus(ctx, run.id, from, domain.RunStateTimedOut, map[string]any{
				"finished_at": time.Now(), "error": "run timeout",
			}))
			assert.Equal(t, domain.RunStateTimedOut, lifecycleState(t, ctx, run.id))
			rec.do("Write", []any{"deadline"}, wftrace.Run("timed_out"), wftrace.Set("open", false))
			var open int
			require.NoError(t, testDB.Pool.QueryRow(ctx,
				`SELECT count(*) FROM run_attempts WHERE run_id = $1 AND outcome IS NULL`, run.id).Scan(&open))
			assert.Zero(t, open, "the end closes the attempt of the call")
			late := saveLifecycleStep(t, ctx, q, run, store.WorkflowStepWrite{Name: "ship", Type: "run", State: "completed"})
			assert.NotEqual(t, store.WorkflowSaved, late.Verdict, "the call under way can save nothing after the end")
			rec.see()
			rec.conform()
		})
	}
}

func TestConform_WorkflowCancelOfAParentEndsItsChildren(t *testing.T) { // WFL-162
	ctx := context.Background()
	mustClean(t, ctx)
	q := mustStore(t)
	parent := mustLifecycleRun(t, ctx, newID(), "")
	// The recording follows the parent and its first child; the model has one child.
	rec := deadlineTrace(t, true)
	mustClaimLifecycleRun(t, ctx, &parent)
	rec.do("Claim", nil, wftrace.Run("running"), wftrace.Set("open", true))
	first := mustLifecycleRun(t, ctx, parent.project, parent.id)
	mustClaimLifecycleRun(t, ctx, &first)
	rec.do("Invoke", nil, wftrace.Set("child", "running"))
	second := mustLifecycleRun(t, ctx, parent.project, parent.id)

	control, err := q.CancelWorkflowRun(ctx, parent.scope(t), parent.id, "", time.Now())
	require.NoError(t, err)
	assert.EqualValues(t, 2, control.Children)
	assert.Equal(t, domain.RunStateCanceled, lifecycleState(t, ctx, first.id))
	assert.Equal(t, domain.RunStateCanceled, lifecycleState(t, ctx, second.id))
	rec.do("Write", []any{"cancel"}, wftrace.Run("canceled"), wftrace.Set("open", false))
	rec.do("CancelChild", nil, wftrace.Set("child", "canceled"))
	late := saveLifecycleStep(t, ctx, q, first, store.WorkflowStepWrite{Name: "charge", Type: "run", State: "completed"})
	assert.Equal(t, store.WorkflowRunEnded, late.Verdict, "the call of the child hears the cancel at its next save")
	rec.see()
	rec.conform()
}

// sleepingCall claims the run, saves its first step and a step.sleep, and ends the call waiting: the run of the
// model up to its wait.
func sleepingCall(t *testing.T, ctx context.Context, q *store.Queries, run *lifecycleRun, rec *wfTrace, key uuid.UUID) {
	t.Helper()
	mustClaimLifecycleRun(t, ctx, run)
	rec.do("Claim", nil, claimed(1)...)
	saveLifecycleStep(t, ctx, q, *run, store.WorkflowStepWrite{Name: "charge", Type: "run", State: "completed"})
	rec.do("Save", []any{1}, wftrace.Step("1", 1))
	saveLifecycleStep(t, ctx, q, *run, store.WorkflowStepWrite{Key: key, Name: "nap", Type: "sleep", State: "waiting"})
	rec.do("OpenWait", []any{1}, wftrace.Set("wait", "open"))
	endLifecycleCall(t, ctx, q, *run, store.WorkflowCallMove{To: domain.RunStateWaiting})
	require.Equal(t, domain.RunStateWaiting, lifecycleState(t, ctx, run.id))
	rec.do("Suspend", []any{1}, wftrace.Run("waiting"), wftrace.Set("open", false))
}

// coldRouteAnnouncer answers its first announce as the queue does under DeferRouteSetup on a route this process has
// not set up, and sends the events once PrepareRoutes has run.
type coldRouteAnnouncer struct {
	passes    int
	prepared  []string
	announced []*domain.JobRun
}

type coldRouteError struct{ key string }

func (e coldRouteError) Error() string                 { return "queue route is not set up: " + e.key }
func (e coldRouteError) UnpreparedRouteKeys() []string { return []string{e.key} }

func (a *coldRouteAnnouncer) AnnounceQueuedInTx(_ context.Context, _ store.DBTX, runs []*domain.JobRun) error {
	a.passes++
	if len(a.prepared) == 0 {
		return coldRouteError{key: "http"}
	}
	a.announced = append(a.announced, runs...)
	return nil
}

func (a *coldRouteAnnouncer) PrepareRoutes(_ context.Context, routeKeys []string) error {
	a.prepared = append(a.prepared, routeKeys...)
	return nil
}
