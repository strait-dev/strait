//go:build integration

package workflows

import (
	"context"
	"encoding/json"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil/tracelog"
	"strait/internal/testutil/tracelog/wftrace"
)

// The models a trigger is checked against. A trigger is the Init of both: workflowcall has no
// action that creates a run, so a new run must be its first state, and workflowversion pins the
// run to the version that is current then.
var (
	workflowCallModel    = tracelog.Model{Spec: filepath.Join("..", "..", "specs", "workflowcall", "WorkflowCall.tla")}
	workflowVersionModel = tracelog.Model{Spec: filepath.Join("..", "..", "specs", "workflowversion", "WorkflowVersion.tla")}
	// deadlineModel checks the ends that are not the run's own outcome: a cancel and the end of the start
	// window. The clock of the model may tick before a sweep reads a run as due, so one step may be hidden.
	deadlineModel = tracelog.Model{Spec: filepath.Join("..", "..", "specs", "deadline", "Deadline.tla"), Hidden: 1}
)

// deadlineState reads a run in the names of deadline: its state, whether it was ever claimed, whether
// an attempt is open, how many moves ended it, and its saves. A trigger makes no child.
func (w *registerWorld) deadlineState(t *testing.T, runID string) []wftrace.Change {
	t.Helper()
	var state string
	var started, open bool
	var saves int64
	require.NoError(t, w.pool.QueryRow(context.Background(), `
		SELECT r.state,
		       EXISTS (SELECT 1 FROM run_attempts a WHERE a.run_id = r.id),
		       EXISTS (SELECT 1 FROM run_attempts a WHERE a.run_id = r.id AND a.outcome IS NULL),
		       (SELECT count(*) FROM workflow_run_steps s WHERE s.run_id = r.id)
		FROM runs r WHERE r.id = $1`, runID).Scan(&state, &started, &open, &saves))
	ends := 0
	if domain.RunStateName(state).IsFinal() {
		ends = 1
	}
	return []wftrace.Change{
		wftrace.Run(state), wftrace.Set("started", started), wftrace.Set("open", open), wftrace.Set("saves", saves),
		wftrace.Set("ends", ends), wftrace.Set("child", "none"),
	}
}

// callState reads a run in the names of workflowcall: its state, its newest claim, whether an
// attempt is open, and its journal of three steps. No wait exists before the first call.
func (w *registerWorld) callState(t *testing.T, runID string) []wftrace.Change {
	t.Helper()
	var state string
	var claim, steps int64
	var open bool
	require.NoError(t, w.pool.QueryRow(context.Background(), `
		SELECT r.state,
		       COALESCE((SELECT max(a.claim_generation) FROM run_attempts a WHERE a.run_id = r.id), 0),
		       EXISTS (SELECT 1 FROM run_attempts a WHERE a.run_id = r.id AND a.outcome IS NULL),
		       (SELECT count(*) FROM workflow_run_steps s WHERE s.run_id = r.id)
		FROM runs r WHERE r.id = $1`, runID).Scan(&state, &claim, &open, &steps))
	require.Zero(t, steps, "a trigger saves no step")
	return []wftrace.Change{
		wftrace.Run(state), wftrace.Set("claim", claim), wftrace.Set("open", open),
		wftrace.Step("1", 0), wftrace.Step("2", 0), wftrace.Step("3", 0), wftrace.Set("wait", "none"),
	}
}

// versionState reads a run in the names of workflowversion: its state, whether an attempt is open,
// the place of its version and of the current version among the versions of its workflow.
func (w *registerWorld) versionState(t *testing.T, runID string) []wftrace.Change {
	t.Helper()
	var state string
	var pin, deployed int64
	var live bool
	require.NoError(t, w.pool.QueryRow(context.Background(), `
		WITH places AS (
			SELECT v.id, row_number() OVER (ORDER BY v.created_at, v.id) AS place
			FROM workflow_versions v JOIN runs r ON r.definition_id = v.workflow_id WHERE r.id = $1)
		SELECT r.state,
		       EXISTS (SELECT 1 FROM run_attempts a WHERE a.run_id = r.id AND a.outcome IS NULL),
		       (SELECT place FROM places WHERE id = r.version_id),
		       (SELECT p.place FROM places p JOIN workflows f ON f.current_version_id = p.id WHERE f.id = r.definition_id)
		FROM runs r WHERE r.id = $1`, runID).Scan(&state, &live, &pin, &deployed))
	return []wftrace.Change{wftrace.Run(state), wftrace.Set("live", live), wftrace.Set("pin", pin), wftrace.Set("deployed", deployed)}
}

func (w *registerWorld) trigger(t *testing.T, req *TriggerRequest) (*domain.WorkflowRun, bool) {
	t.Helper()
	run, fresh, err := w.service.Trigger(context.Background(), w.scope, req)
	require.NoError(t, err)
	return run, fresh
}

func (w *registerWorld) runs(t *testing.T) int {
	t.Helper()
	return w.count(t, `SELECT count(*) FROM runs WHERE project_id = $1`, w.project)
}

func (w *registerWorld) createdEvents(t *testing.T) int {
	t.Helper()
	return w.count(t, `SELECT count(*) FROM event_outbox WHERE project_id = $1 AND topic = 'run.created'`, w.project)
}

func (w *registerWorld) expire(t *testing.T, runID string) {
	t.Helper()
	w.end(t, runID, domain.RunStateExpired)
}

func (w *registerWorld) end(t *testing.T, runID string, to domain.RunStateName) {
	t.Helper()
	results, err := w.queries.MoveRuns(context.Background(), []store.RunMove{{
		RunID: runID, From: domain.RunStateQueued, To: to,
		Fields: store.RunFields{FinishedAt: store.WriteTime(time.Now()), Error: store.WriteValue("run " + string(to))},
	}})
	require.NoError(t, err)
	require.NoError(t, results[0])
}

func TestConform_WFL001_ATriggerCreatesAQueuedRunPinnedToTheCurrentVersion(t *testing.T) {
	t.Parallel()
	w := newRegisterWorld(t)
	reply := w.register(t, registration("v1"))

	run, fresh := w.trigger(t, &TriggerRequest{Slug: "order", Payload: json.RawMessage(`{"order":42}`)})
	assert.True(t, fresh)
	assert.Equal(t, string(domain.RunStateQueued), string(run.State))
	assert.Equal(t, reply.Workflows[0].WorkflowID, run.WorkflowID)
	assert.Equal(t, "v1", run.CodeVersion)

	var kind, state, versionID, payload string
	require.NoError(t, w.pool.QueryRow(context.Background(),
		`SELECT kind, state, version_id::text, payload::text FROM runs WHERE id = $1`, run.ID,
	).Scan(&kind, &state, &versionID, &payload))
	assert.Equal(t, "workflow", kind)
	assert.Equal(t, "queued", state)
	assert.Equal(t, run.VersionID, versionID)
	assert.JSONEq(t, `{"order":42}`, payload)
	assert.Equal(t, 1, w.createdEvents(t), "the run and its run.created event commit together")
	trace := wftrace.New(wftrace.Vars{}, w.callState(t, run.ID)...)
	tracelog.Conform(t, trace.Log(), workflowCallModel)

	byID, _ := w.trigger(t, &TriggerRequest{WorkflowID: run.WorkflowID})
	assert.Equal(t, run.VersionID, byID.VersionID, "an id names the same workflow as its slug")
}

func TestConform_WFL002_ARepeatedKeyWithinTheWindowReturnsTheFirstRun(t *testing.T) {
	t.Parallel()
	w := newRegisterWorld(t)
	w.register(t, registration("v1"))

	first, fresh := w.trigger(t, &TriggerRequest{Slug: "order", IdempotencyKey: "order-42"})
	require.True(t, fresh)
	again, fresh := w.trigger(t, &TriggerRequest{Slug: "order", IdempotencyKey: "order-42"})
	assert.False(t, fresh)
	assert.Equal(t, first.ID, again.ID)
	assert.Equal(t, 1, w.runs(t))
	assert.Equal(t, 1, w.createdEvents(t))
	// The repeat changes nothing of the first run: the same state again, a stutter of the model.
	trace := wftrace.New(wftrace.Vars{}, w.callState(t, first.ID)...)
	require.NoError(t, trace.See(w.callState(t, again.ID)...))
	tracelog.Conform(t, trace.Log(), workflowCallModel)
}

func TestConform_WFL003_AKeyReusedAfterTheWindowCreatesANewRun(t *testing.T) {
	t.Parallel()
	w := newRegisterWorld(t)
	w.register(t, registration("v1"))

	first, _ := w.trigger(t, &TriggerRequest{Slug: "order", IdempotencyKey: "order-42"})
	ended := wftrace.New(wftrace.Vars{}, w.deadlineState(t, first.ID)...)
	// An expired run keeps its key past the window, so the first run ends canceled.
	require.NoError(t, ended.Record("Ask", []any{"cancel"}, w.deadlineState(t, first.ID)...))
	w.end(t, first.ID, domain.RunStateCanceled)
	require.NoError(t, ended.Record("Write", []any{"cancel"}, w.deadlineState(t, first.ID)...))
	tracelog.Conform(t, ended.Log(), deadlineModel)
	_, err := w.pool.Exec(context.Background(),
		`UPDATE trigger_keys SET expires_at = now() - interval '1 second' WHERE run_id = $1`, first.ID)
	require.NoError(t, err)

	next, fresh := w.trigger(t, &TriggerRequest{Slug: "order", IdempotencyKey: "order-42"})
	assert.True(t, fresh)
	assert.NotEqual(t, first.ID, next.ID)
	assert.Equal(t, 2, w.runs(t))
	// The run made after the window is a new run: the first state of workflowcall.
	tracelog.Conform(t, wftrace.New(wftrace.Vars{}, w.callState(t, next.ID)...).Log(), workflowCallModel)
}

func TestWFL004_ADisabledWorkflowIsRefusedAndWritesNothing(t *testing.T) {
	t.Parallel()
	w := newRegisterWorld(t)
	w.register(t, registration("v1"))
	_, err := w.pool.Exec(context.Background(), `UPDATE workflows SET enabled = false WHERE project_id = $1`, w.project)
	require.NoError(t, err)

	_, _, err = w.service.Trigger(context.Background(), w.scope, &TriggerRequest{Slug: "order", IdempotencyKey: "k"})
	assert.Equal(t, CodeConflict, registerRefusal(t, err).Code)
	assert.Equal(t, 0, w.runs(t))
	assert.Equal(t, 0, w.createdEvents(t))
	assert.Equal(t, 0, w.count(t, `SELECT count(*) FROM trigger_keys WHERE project_id = $1`, w.project))
}

func TestWFL005_AnotherProjectGetsNotFoundAndWritesNothing(t *testing.T) {
	t.Parallel()
	w := newRegisterWorld(t)
	reply := w.register(t, registration("v1"))
	other, err := store.NewProjectScope(w.newProject(t))
	require.NoError(t, err)

	for name, req := range map[string]*TriggerRequest{
		"by id":   {WorkflowID: reply.Workflows[0].WorkflowID},
		"by slug": {Slug: "order"},
	} {
		_, _, err := w.service.Trigger(context.Background(), other, req)
		assert.Equal(t, CodeNotFound, registerRefusal(t, err).Code, name)
	}
	assert.Equal(t, 0, w.count(t, `SELECT count(*) FROM runs`))
	assert.Equal(t, 0, w.count(t, `SELECT count(*) FROM event_outbox WHERE topic = 'run.created'`))
}

func TestTriggerChecksTheInputSchema(t *testing.T) {
	t.Parallel()
	w := newRegisterWorld(t)
	w.register(t, registration("v1", domain.WorkflowDefinitionInput{
		Slug: "order", InputSchema: json.RawMessage(`{"type":"object","required":["order"]}`),
	}))

	_, _, err := w.service.Trigger(context.Background(), w.scope, &TriggerRequest{Slug: "order", Payload: json.RawMessage(`{}`)})
	assert.Equal(t, CodeBadRequest, registerRefusal(t, err).Code)
	assert.Equal(t, 0, w.runs(t))
	w.trigger(t, &TriggerRequest{Slug: "order", Payload: json.RawMessage(`{"order":1}`)})
}

func TestConform_WFL104_ARunNotStartedWithinItsWindowEndsExpired(t *testing.T) {
	t.Parallel()
	w := newRegisterWorld(t)
	ctx := context.Background()
	w.register(t, registration("v1"))

	run, _ := w.trigger(t, &TriggerRequest{Slug: "order", StartWithin: time.Minute})
	trace := wftrace.New(wftrace.Vars{}, w.deadlineState(t, run.ID)...)
	require.NotNil(t, run.ExpiresAt)
	assert.WithinDuration(t, time.Now().Add(time.Minute), *run.ExpiresAt, 10*time.Second)
	_, err := w.pool.Exec(ctx, `UPDATE runs SET expires_at = now() - interval '1 second' WHERE id = $1`, run.ID)
	require.NoError(t, err)

	expired, err := w.queries.ListExpiredRuns(ctx)
	require.NoError(t, err)
	ids := make([]string, 0, len(expired))
	for i := range expired {
		ids = append(ids, expired[i].ID)
	}
	require.Contains(t, ids, run.ID, "the reaper finds a workflow run past its start window")
	require.NoError(t, trace.Record("Ask", []any{"expire"}, w.deadlineState(t, run.ID)...))
	w.expire(t, run.ID)
	require.NoError(t, trace.Record("Write", []any{"expire"}, w.deadlineState(t, run.ID)...))
	tracelog.Conform(t, trace.Log(), deadlineModel)
	got, err := w.queries.GetWorkflowRun(ctx, w.scope, run.ID)
	require.NoError(t, err)
	assert.Equal(t, string(domain.RunStateExpired), string(got.State))
}
