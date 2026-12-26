//go:build integration

package workflows_test

import (
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/pipelines"
	"strait/internal/store"
	"strait/internal/testutil/tracelog"
	"strait/internal/testutil/tracelog/wftrace"
	"strait/internal/workflows"
)

// The end of a run while a select of it waits: a cancel, and the run timeout of a select that nothing decides.

// labelCanceled is a branch of a select named canceled, which waits for an event of its own.
const labelCanceled = "canceled"

// conformSelectWaits checks the recording against specs/workflowwait in its select configuration, with the shape
// given in place of its own: the waits of the shape are the branches of one select.
func conformSelectWaits(t *testing.T, shape waitShape, rec *wftrace.Recorder) {
	t.Helper()
	const specs = "../../specs/workflowwait"
	dir := t.TempDir()
	for _, name := range []string{"WorkflowWait.tla", "RunFSM.tla"} {
		body, err := os.ReadFile(filepath.Join(specs, name))
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(filepath.Join(dir, name), body, 0o600))
	}
	quoted := make([]string, len(shape.kind))
	for i, k := range shape.kind {
		quoted[i] = `"` + k + `"`
	}
	module := "---- MODULE SelectShape ----\nEXTENDS WorkflowWait\n" +
		"KindShape == <<" + strings.Join(quoted, ", ") + ">>\n" +
		"DurShape == <<" + strings.Join(shape.dur, ", ") + ">>\n" +
		"AfterShape == <<" + strings.Join(shape.after, ", ") + ">>\n====\n"
	spec := filepath.Join(dir, "SelectShape.tla")
	require.NoError(t, os.WriteFile(spec, []byte(module), 0o600))
	base, err := os.ReadFile(filepath.Join(specs, "WorkflowWaitSelect.cfg"))
	require.NoError(t, err)
	config := strings.NewReplacer("Kind <- KindSelect", "Kind <- KindShape", "Dur <- DurSelect", "Dur <- DurShape",
		"After <- AfterSelect", "After <- AfterShape").Replace(string(base))
	require.Contains(t, config, "Kind <- KindShape", "the select configuration of specs/workflowwait changed its shape")
	require.Contains(t, config, "Group = {1, 2}", "the select configuration of specs/workflowwait changed its group")
	cfg := filepath.Join(dir, "SelectShape.cfg")
	require.NoError(t, os.WriteFile(cfg, []byte(config), 0o600))
	tracelog.Conform(t, rec.Log(), tracelog.Model{Spec: spec, Config: cfg, Hidden: 6})
}

// selectOfRun opens the select of a run in its first call, which then waits on it, and records both.
func selectOfRun(t *testing.T, s *selectDB, rec *wftrace.Recorder, step store.WorkflowWaitStep, opened ...wftrace.Change) string {
	t.Helper()
	run := s.run(t)
	require.NoError(t, rec.Record("Create", nil, wftrace.Set("created", true)))
	require.NoError(t, rec.Record("Claim", nil, wftrace.Run("running")))
	saved := s.open(t, run, 0, step)
	require.Equal(t, store.StepStateWaiting, saved.State)
	// One save opens every wait of the select: the model opens them one transaction each, so all but the last
	// are steps it hides.
	require.NoError(t, rec.Record("OpenCommit", nil, opened...))
	s.waitOn(t, run)
	require.NoError(t, rec.Record("Suspend", nil, wftrace.Run("waiting")))
	return run
}

// WFL-123: a run whose select has a branch named canceled, and a timeout branch, is canceled while it waits. The
// run is canceled at once, in the statement of the cancel. No branch fires: the canceled branch waits for its own
// event like any other and is not a hook of the run cancel (the code's answer to WFL-Q14), and an event for it or
// for the select later is stored and changes nothing. Recorded against the select configuration of
// specs/workflowwait.
func TestConform_WFL123_ACancelEndsARunWhoseSelectWaitsAndFiresNoBranch(t *testing.T) {
	s := newSelectDB(t, "workflows-select-cancel")
	shape := waitShape{kind: []string{"event", "sleep"}, dur: []string{"Never", "2"}, after: []string{"{}", "{}"}}
	rec := wftrace.New(wftrace.Vars{}, shape.start()...)
	key := "order.canceled"
	run := selectOfRun(t, s, rec, selectStep(
		store.WorkflowWaitSpec{Label: labelCanceled, Kind: store.WorkflowWaitEvent, EventKey: key}, timeoutBranch(),
	), wftrace.Wait("1", "open"), wftrace.Wait("2", "open"))

	scope, err := store.NewProjectScope(s.project)
	require.NoError(t, err)
	control, err := s.q.CancelWorkflowRun(t.Context(), scope, run, "canceled by a person", time.Now())
	require.NoError(t, err)
	assert.Equal(t, store.WorkflowRunControl{From: domain.RunStateWaiting, To: domain.RunStateCanceled, Changed: true}, control)
	state, _ := s.runRow(t, run)
	assert.Equal(t, string(domain.RunStateCanceled), state, "the run is canceled at once")
	row := s.decision(t, run)
	assert.Equal(t, store.StepStateWaiting, row.State, "the cancel decides no branch")
	assert.Empty(t, row.DecidedBy)
	require.NoError(t, rec.Record("Cancel", nil, wftrace.Run("canceled"), wftrace.Wait("1", "closed"), wftrace.Wait("2", "closed")))

	// The event of the canceled branch arrives after the cancel: the timers close the waits of the ended run and
	// give no result.
	s.sendEvent(t, key, `{"by":"ana"}`)
	require.NoError(t, rec.Record("EventCommit", []any{1}, wftrace.Set("log", []any{1})))
	s.fire(t)
	assert.Equal(t, map[string]string{labelCanceled: store.WorkflowWaitCanceled, labelTimeout: store.WorkflowWaitCanceled},
		s.waitStates(t, run), "both waits are closed as canceled")
	assert.Equal(t, row, s.decision(t, run), "no branch fired")
	state, _ = s.runRow(t, run)
	assert.Equal(t, string(domain.RunStateCanceled), state)
	var stored int
	require.NoError(t, s.pool.QueryRow(t.Context(),
		`SELECT count(*) FROM events WHERE project_id = $1 AND event_key = $2`, s.project, key).Scan(&stored))
	assert.Equal(t, 1, stored, "the event is stored")

	again, err := s.q.CancelWorkflowRun(t.Context(), scope, run, "again", time.Now())
	require.NoError(t, err)
	assert.False(t, again.Changed, "a second cancel changes nothing")
	require.NoError(t, rec.See())
	conformSelectWaits(t, shape, rec)
}

// WFL-124: a select with no timeout branch whose event never comes. The run waits through the days: the timers
// of workflow waits have nothing due and change nothing. At its run timeout the run_deadline timer, fired by the
// timer driver as the server runs it, ends the run timed_out, and the select is never decided. Recorded against
// specs/workflowwait: the select of one event branch is one event wait, and the run timeout is the model's end of
// the run by a move (EndMove), which the select configuration leaves out.
func TestConform_WFL124_ASelectWithoutTimeoutWaitsUntilTheRunTimeout(t *testing.T) {
	s := newSelectDB(t, "workflows-select-run-timeout")
	shape := waitShape{kind: []string{"event"}, dur: []string{"Never"}, after: []string{"{}"}}
	rec := wftrace.New(wftrace.Vars{}, shape.start()...)
	run := selectOfRun(t, s, rec, selectStep(eventBranch("order.approved")), wftrace.Wait("1", "open"))

	// The run timeout of 3 days, with the timer every run insert writes for it (runTimerEffect).
	_, err := s.pool.Exec(t.Context(), `
		WITH r AS (UPDATE runs SET deadline_at = now() + interval '3 days' WHERE id = $1 RETURNING id, project_id, environment_id, deadline_at)
		INSERT INTO timers (kind, subject_id, project_id, environment_id, fire_at)
		SELECT 'run_deadline', id::text, project_id, environment_id, deadline_at FROM r`, run)
	require.NoError(t, err)

	logger := slog.New(slog.DiscardHandler)
	driver := pipelines.NewTimerDriver(s.q, pipelines.NewStepCallback(s.q, nil, logger), "", logger,
		workflows.NewWaitTimers(s.q, nil, logger))
	fired, err := driver.FireDue(t.Context())
	require.NoError(t, err)
	assert.Zero(t, fired, "nothing is due before the run timeout")
	state, _ := s.runRow(t, run)
	assert.Equal(t, string(domain.RunStateWaiting), state, "the run waits")
	assert.Equal(t, store.StepStateWaiting, s.decision(t, run).State)
	assert.Equal(t, map[string]string{labelApproved: store.WorkflowWaitOpen}, s.waitStates(t, run))

	// Days pass: the run timeout comes.
	_, err = s.pool.Exec(t.Context(), `
		WITH r AS (UPDATE runs SET deadline_at = now() - interval '1 second' WHERE id = $1 RETURNING id)
		UPDATE timers SET fire_at = now() - interval '1 second'
		WHERE kind = 'run_deadline' AND subject_id IN (SELECT id::text FROM r)`, run)
	require.NoError(t, err)
	fired, err = driver.FireDue(t.Context())
	require.NoError(t, err)
	assert.Equal(t, 1, fired, "the run_deadline timer fires")
	var runError string
	require.NoError(t, s.pool.QueryRow(t.Context(), `SELECT state, COALESCE(error, '') FROM runs WHERE id = $1`, run).
		Scan(&state, &runError))
	assert.Equal(t, string(domain.RunStateTimedOut), state, "the run ends timed_out")
	assert.Equal(t, "run timeout exceeded", runError)
	require.NoError(t, rec.Record("EndMove", []any{"timed_out"}, wftrace.Run("timed_out"), wftrace.Wait("1", "closed")))

	// An event after the end is stored and decides nothing; the timers close the wait of the ended run.
	s.sendEvent(t, "order.approved", `{"by":"late"}`)
	require.NoError(t, rec.Record("EventCommit", []any{1}, wftrace.Set("log", []any{1})))
	_, err = driver.FireDue(t.Context())
	require.NoError(t, err)
	row := s.decision(t, run)
	assert.Equal(t, store.StepStateWaiting, row.State, "the select is never decided")
	assert.Empty(t, row.DecidedBy)
	assert.Equal(t, map[string]string{labelApproved: store.WorkflowWaitCanceled}, s.waitStates(t, run))
	state, _ = s.runRow(t, run)
	assert.Equal(t, string(domain.RunStateTimedOut), state)
	require.NoError(t, rec.See())
	shape.conform(t, rec)
}
