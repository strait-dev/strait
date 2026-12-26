//go:build integration

package store_test

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
	"strait/internal/testutil/tracelog/wftrace"
)

// workflowWaits is a database of its own with one project and a definition id to hang runs on.
type workflowWaits struct {
	*testutil.TestDB

	q          *store.Queries
	project    string
	definition string
	jobSlug    string
}

func newWorkflowWaits(t *testing.T) *workflowWaits {
	t.Helper()
	ctx := t.Context()
	db, err := testutil.SetupSharedTestDB(ctx, "../../migrations", "store-workflow-waits")
	require.NoError(t, err)
	t.Cleanup(func() { db.Cleanup(context.WithoutCancel(ctx)) })
	q := store.New(db.Pool)
	project := newID()
	require.NoError(t, q.CreateProject(ctx, &domain.Project{ID: project, OrgID: "org-workflow-waits", Name: "workflow waits"}))
	job := mustCreateJob(t, ctx, q, project)
	return &workflowWaits{TestDB: db, q: q, project: project, definition: job.ID, jobSlug: job.Slug}
}

// runningWorkflow writes a workflow run that a call holds under claim 1, attempt 1.
func (w *workflowWaits) runningWorkflow(t *testing.T) string {
	t.Helper()
	id := newID()
	_, err := w.Pool.Exec(t.Context(), `
		WITH run AS (
			INSERT INTO runs (id, project_id, kind, definition_id, state, created_at, queued_at, started_at, attempt,
				ready_generation)
			VALUES ($1, $2, 'workflow', $3, 'running', clock_timestamp(), now(), now(), 1, 1)
			RETURNING id, project_id
		)
		INSERT INTO run_attempts (run_id, project_id, attempt_number, claim_generation, heartbeat_at)
		SELECT id, project_id, 1, 1, now() FROM run`, id, w.project, w.definition)
	require.NoError(t, err)
	return id
}

func (w *workflowWaits) send(t *testing.T, key, payload string) string {
	t.Helper()
	event := &domain.KeyEvent{
		EventKey: key, Payload: json.RawMessage(payload),
		Reach: domain.EventReach{AnyEnvironment: true, Jobs: true},
	}
	require.NoError(t, w.q.SendKeyEvent(t.Context(), scopedProject(w.project), event))
	return event.ID
}

func (w *workflowWaits) open(t *testing.T, run string, met int, steps ...store.WorkflowWaitStep) store.WorkflowSaveAnswer {
	t.Helper()
	answer, err := w.q.OpenWorkflowWaits(t.Context(), store.WorkflowWaitOpening{
		RunID: run, ProjectID: w.project, Attempt: 1, Claim: 1, Met: met, MaxSteps: 1000, Steps: steps,
	}, func(json.RawMessage, json.RawMessage) bool { return true })
	require.NoError(t, err)
	return answer
}

func waitStepOf(name string, kind domain.StepType, spec store.WorkflowWaitSpec) store.WorkflowWaitStep {
	return store.WorkflowWaitStep{
		Key: domain.StepKey("", name, 0), Name: name, Type: string(kind), Waits: []store.WorkflowWaitSpec{spec},
	}
}

type workflowWaitRow struct {
	State, Kind string
	Matched     *string
	Due         bool
}

func (w *workflowWaits) waitRows(t *testing.T, run string) []workflowWaitRow {
	t.Helper()
	rows, err := w.Pool.Query(t.Context(), `
		SELECT state, kind, matched_event_id::text, due_at IS NOT NULL FROM workflow_run_waits
		WHERE run_id = $1 ORDER BY opened_at, id`, run)
	require.NoError(t, err)
	defer rows.Close()
	var out []workflowWaitRow
	for rows.Next() {
		var row workflowWaitRow
		require.NoError(t, rows.Scan(&row.State, &row.Kind, &row.Matched, &row.Due))
		out = append(out, row)
	}
	require.NoError(t, rows.Err())
	return out
}

func (w *workflowWaits) timers(t *testing.T, kind store.TimerKind) int {
	t.Helper()
	var n int
	require.NoError(t, w.Pool.QueryRow(t.Context(),
		`SELECT count(*) FROM timers WHERE kind = $1 AND project_id = $2`, string(kind), w.project).Scan(&n))
	return n
}

// WFL-084: an event sent after the run started and before the wait opened is taken at once, the run does not
// wait, and the event is used once: a second wait on the key stays open. An event sent before the run started
// is not taken. Recorded against specs/workflowwait: two event waits, the second opened after the first.
func TestConform_WFL084_AnEarlyEventIsTakenOnceAndOnlyAfterTheRunStarted(t *testing.T) {
	w := newWorkflowWaits(t)
	shape := waitShape{kind: []string{"event", "event"}, dur: []string{"Never", "Never"}, after: []string{"{}", "{1}"}}
	rec := shape.recorder()

	before := w.send(t, "order.paid", `{"n":0}`)
	record(t, rec, "EventCommit", []any{1}, wftrace.Set("log", []any{1}))
	run := w.runningWorkflow(t)
	record(t, rec, "Create", nil, wftrace.Set("created", true))
	record(t, rec, "Claim", nil, wftrace.Run("running"))
	early := w.send(t, "order.paid", `{"n":1}`)
	record(t, rec, "EventCommit", []any{2}, wftrace.Set("log", []any{1, 2}))
	require.NotEqual(t, before, early)
	assert.Equal(t, 2, w.timers(t, store.TimerWorkflowEvent), "each event asks for a delivery to workflow waits")

	spec := store.WorkflowWaitSpec{Kind: store.WorkflowWaitEvent, EventKey: "order.paid"}
	answer := w.open(t, run, 0, waitStepOf("first", domain.StepTypeWaitForEvent, spec))
	require.Equal(t, store.WorkflowSaved, answer.Verdict)
	require.Len(t, answer.Steps, 1)
	assert.Equal(t, store.StepStateCompleted, answer.Steps[0].State)
	assert.JSONEq(t, `{"n":1}`, string(answer.Steps[0].Result))
	record(t, rec, "OpenCommit", nil, wftrace.Wait("1", "event"), wftrace.SetKey("got", "1", 2))
	// The reply carries the result: the code hears it and opens the next wait.
	record(t, rec, "Hear", nil)

	answer = w.open(t, run, -1, waitStepOf("second", domain.StepTypeWaitForEvent, spec))
	require.Equal(t, store.WorkflowSaved, answer.Verdict)
	assert.Equal(t, store.StepStateWaiting, answer.Steps[0].State)
	record(t, rec, "OpenCommit", nil, wftrace.Wait("2", "open"))

	rows := w.waitRows(t, run)
	require.Len(t, rows, 2)
	assert.Equal(t, store.WorkflowWaitResolved, rows[0].State)
	require.NotNil(t, rows[0].Matched)
	assert.Equal(t, early, *rows[0].Matched)
	assert.Equal(t, store.WorkflowWaitOpen, rows[1].State)
	assert.Nil(t, rows[1].Matched)
	shape.conform(t, rec)
}

// WFL-061, WFL-066, WFL-067: a sleep opens a wait with a wake time and a timer; a sleep_until in the past ends at
// once and leaves no wait open; the same save sent again reads the saved rows and opens nothing twice. Recorded
// against specs/workflowwait: a sleep with a due time ahead and one already due, opened in one save.
func TestConform_WFL061_WFL066_WFL067_SleepsOpenOnceByTheDatabaseClock(t *testing.T) {
	w := newWorkflowWaits(t)
	shape := waitShape{kind: []string{"sleep", "sleep"}, dur: []string{"2", "0"}, after: []string{"{}", "{}"}}
	rec := shape.recorder()
	run := w.runningWorkflow(t)
	record(t, rec, "Create", nil, wftrace.Set("created", true))
	record(t, rec, "Claim", nil, wftrace.Run("running"))

	past := time.Now().Add(-time.Hour).UTC()
	steps := []store.WorkflowWaitStep{
		waitStepOf("nap", domain.StepTypeSleep, store.WorkflowWaitSpec{Kind: store.WorkflowWaitSleep, Sleep: 24 * time.Hour}),
		waitStepOf("late", domain.StepTypeSleepUntil, store.WorkflowWaitSpec{Kind: store.WorkflowWaitSleep, Until: &past}),
	}
	answer := w.open(t, run, 0, steps...)
	require.Equal(t, store.WorkflowSaved, answer.Verdict)
	require.Len(t, answer.Steps, 2)
	assert.Equal(t, store.StepStateWaiting, answer.Steps[0].State)
	assert.Equal(t, store.StepStateCompleted, answer.Steps[1].State)
	assert.Equal(t, 1, w.timers(t, store.TimerWorkflowWait))
	// One save opens both: the model opens them one transaction each, so the first is a step it hides.
	record(t, rec, "OpenCommit", nil, wftrace.Wait("1", "open"), wftrace.Wait("2", "timeout"))

	again := w.open(t, run, -1, steps...)
	require.Equal(t, store.WorkflowSaved, again.Verdict)
	require.Len(t, again.Steps, 2)
	assert.False(t, again.Steps[0].Fresh, "a save sent again reads the saved row")
	assert.Equal(t, store.StepStateWaiting, again.Steps[0].State)
	require.NoError(t, rec.See())

	rows := w.waitRows(t, run)
	require.Len(t, rows, 1, "the past sleep_until leaves no wait, and the repeat opens nothing")
	assert.Equal(t, store.WorkflowWaitOpen, rows[0].State)
	assert.True(t, rows[0].Due)
	assert.Equal(t, 1, w.timers(t, store.TimerWorkflowWait))
	shape.conform(t, rec)
}

// A save under a claim the run no longer has writes nothing. Recorded against specs/workflowwait: the stale save
// is no step of the model, and the state stays as it was.
func TestConform_WaitsOpenOnlyUnderTheClaimOfTheRun(t *testing.T) {
	w := newWorkflowWaits(t)
	shape := waitShape{kind: []string{"sleep"}, dur: []string{"1"}, after: []string{"{}"}}
	rec := shape.recorder()
	run := w.runningWorkflow(t)
	record(t, rec, "Create", nil, wftrace.Set("created", true))
	record(t, rec, "Claim", nil, wftrace.Run("running"))

	answer, err := w.q.OpenWorkflowWaits(t.Context(), store.WorkflowWaitOpening{
		RunID: run, ProjectID: w.project, Attempt: 1, Claim: 2, Met: 0, MaxSteps: 1000,
		Steps: []store.WorkflowWaitStep{
			waitStepOf("nap", domain.StepTypeSleep, store.WorkflowWaitSpec{Kind: store.WorkflowWaitSleep, Sleep: time.Hour}),
		},
	}, nil)
	require.NoError(t, err)
	assert.Equal(t, store.WorkflowClaimLost, answer.Verdict)
	assert.Empty(t, w.waitRows(t, run))
	assert.Zero(t, w.timers(t, store.TimerWorkflowWait))
	require.NoError(t, rec.See())
	shape.conform(t, rec)
}

// WRK-144: a worker's save on its stream names no attempt. Its wait opens under the open attempt of its claim and
// renews that attempt's lease; under another claim, or naming another attempt, it is refused and writes nothing.
func TestWorkflowWaits_WRK144_AStreamSaveThatNamesNoAttemptTakesTheOpenAttemptOfItsClaim(t *testing.T) {
	w := newWorkflowWaits(t)
	nap := waitStepOf("nap", domain.StepTypeSleep, store.WorkflowWaitSpec{Kind: store.WorkflowWaitSleep, Sleep: time.Hour})
	opening := func(run string, attempt int, claim int64) store.WorkflowSaveAnswer {
		t.Helper()
		answer, err := w.q.OpenWorkflowWaits(t.Context(), store.WorkflowWaitOpening{
			RunID: run, ProjectID: w.project, Attempt: attempt, Claim: claim, Met: 0, MaxSteps: 1000,
			Steps: []store.WorkflowWaitStep{nap},
		}, nil)
		require.NoError(t, err)
		return answer
	}

	stale := w.runningWorkflow(t)
	assert.Equal(t, store.WorkflowClaimLost, opening(stale, 0, 2).Verdict, "another claim")
	assert.Equal(t, store.WorkflowClaimLost, opening(stale, 2, 1).Verdict, "another attempt")
	assert.Empty(t, w.waitRows(t, stale))

	run := w.runningWorkflow(t)
	answer := opening(run, 0, 1)
	require.Equal(t, store.WorkflowSaved, answer.Verdict)
	require.Len(t, answer.Steps, 1)
	assert.Equal(t, store.StepStateWaiting, answer.Steps[0].State)
	rows := w.waitRows(t, run)
	require.Len(t, rows, 1)
	assert.Equal(t, store.WorkflowWaitOpen, rows[0].State)
	var saved bool
	require.NoError(t, w.Pool.QueryRow(t.Context(),
		`SELECT saved_steps FROM run_attempts WHERE run_id = $1 AND attempt_number = 1`, run).Scan(&saved))
	assert.True(t, saved, "the opening renews the lease of the attempt it took")
}

// decideRace saves the row of a race of the run, at the top level, that the branch winner decided.
func (w *workflowWaits) decideRace(t *testing.T, run, name, winner string) {
	t.Helper()
	_, err := w.Pool.Exec(t.Context(), `
		INSERT INTO workflow_run_steps (run_id, step_key, project_id, counter, saved_claim, branch, name, kind, state,
			decided_by)
		VALUES ($1, $2, $3, 0, 1, '', $4, 'race', 'completed', $5)`,
		run, domain.StepKey("", name, 0), w.project, name, winner)
	require.NoError(t, err)
}

// A wait that a branch opens after its race was decided against it closes as it opens and takes no event: the
// event stays for a later wait of the run (specs/workflowselect, rule 3). Recorded against specs/workflowwait:
// the wait of the lost branch never opens, and the event is not used.
func TestConform_AWaitOfALostBranchClosesAsItOpensAndTakesNoEvent(t *testing.T) {
	w := newWorkflowWaits(t)
	shape := waitShape{kind: []string{"event"}, dur: []string{"Never"}, after: []string{"{}"}, raced: "{1}"}
	rec := shape.recorder()
	run := w.runningWorkflow(t)
	record(t, rec, "Create", nil, wftrace.Set("created", true), wftrace.Set("lost", []any{}))
	record(t, rec, "Claim", nil, wftrace.Run("running"))
	w.send(t, "order.paid", `{}`)
	record(t, rec, "EventCommit", []any{1}, wftrace.Set("log", []any{1}))
	w.decideRace(t, run, "first", "b")
	record(t, rec, "Lose", []any{1}, wftrace.Set("lost", []any{1}))

	step := waitStepOf("paid", domain.StepTypeWaitForEvent, store.WorkflowWaitSpec{Kind: store.WorkflowWaitEvent, EventKey: "order.paid"})
	step.Branch = "first:0:a"
	step.Key = domain.StepKey(step.Branch, step.Name, 0)
	answer := w.open(t, run, -1, step)
	require.Equal(t, store.WorkflowSaved, answer.Verdict)
	require.Len(t, answer.Steps, 1)
	assert.Equal(t, store.StepStateFailed, answer.Steps[0].State)
	assert.JSONEq(t, `{"type":"strait.branch_canceled","message":"another branch decided","retry":false}`,
		string(answer.Steps[0].Error))
	assert.Empty(t, w.waitRows(t, run), "no wait opens, so the event stays unused")
	record(t, rec, "OpenCommit", nil, wftrace.Wait("1", "closed"), wftrace.SetKey("got", "1", 0))
	shape.conform(t, rec)
}

// A wait that opened before its race was decided against it is closed before any result is given, and its row
// fails as the save of the race writes it. Recorded against specs/workflowwait, whose Lose closes the wait.
func TestConform_AnOpenWaitOfALostBranchClosesBeforeItTakesAResult(t *testing.T) {
	w := newWorkflowWaits(t)
	shape := waitShape{kind: []string{"event"}, dur: []string{"Never"}, after: []string{"{}"}, raced: "{1}"}
	rec := shape.recorder()
	run := w.runningWorkflow(t)
	record(t, rec, "Create", nil, wftrace.Set("created", true), wftrace.Set("lost", []any{}))
	record(t, rec, "Claim", nil, wftrace.Run("running"))

	step := waitStepOf("paid", domain.StepTypeWaitForEvent, store.WorkflowWaitSpec{Kind: store.WorkflowWaitEvent, EventKey: "order.paid"})
	step.Branch = "first:0:a"
	step.Key = domain.StepKey(step.Branch, step.Name, 0)
	answer := w.open(t, run, -1, step)
	require.Equal(t, store.WorkflowSaved, answer.Verdict)
	assert.Equal(t, store.StepStateWaiting, answer.Steps[0].State)
	record(t, rec, "OpenCommit", nil, wftrace.Wait("1", "open"))
	w.decideRace(t, run, "first", "b")

	require.NoError(t, w.q.RunInTx(store.PlatformContext(t.Context(), store.PlatformScheduler), func(ctx context.Context, tx *store.Queries) error {
		return tx.CloseLostWorkflowWaits(ctx, []string{run})
	}))
	rows := w.waitRows(t, run)
	require.Len(t, rows, 1)
	assert.Equal(t, store.WorkflowWaitCanceled, rows[0].State)
	assert.Nil(t, rows[0].Matched)
	var state string
	require.NoError(t, w.Pool.QueryRow(t.Context(),
		`SELECT state FROM workflow_run_steps WHERE run_id = $1 AND step_key = $2`, run, step.Key).Scan(&state))
	assert.Equal(t, store.StepStateFailed, state)
	record(t, rec, "Lose", []any{1}, wftrace.Set("lost", []any{1}), wftrace.Wait("1", "closed"),
		wftrace.SetKey("got", "1", 0))
	shape.conform(t, rec)
}

// WFL-088, WFL-093: an invoke opens its wait with the id of its child fixed, and the child starts in a later
// transaction under the lock of the parent: a start that is repeated, as after a kill, finds the child and
// starts no second one. The child names its parent and is due at once. Recorded against specs/workflowwait: one
// wait for a child, started by StartKid after the opening, once.
func TestConform_WFL088_WFL093_WFL241_AnInvokeStartsOneChildWithTheIdItsWaitFixed(t *testing.T) {
	w := newWorkflowWaits(t)
	shape := waitShape{kind: []string{"child"}, dur: []string{"Never"}, after: []string{"{}"}}
	rec := shape.recorder()
	run := w.runningWorkflow(t)
	record(t, rec, "Create", nil, wftrace.Set("created", true))
	record(t, rec, "Claim", nil, wftrace.Run("running"))
	// The parent and the job live in an environment, so the child shows which environment it takes.
	env := &domain.Environment{Name: "prd", Slug: "prd-" + newID()}
	require.NoError(t, w.q.CreateEnvironment(t.Context(), scopedProject(w.project), env))
	_, err := w.Pool.Exec(t.Context(), `UPDATE jobs SET environment_id = $2 WHERE id = $1`, w.definition, env.ID)
	require.NoError(t, err)
	_, err = w.Pool.Exec(t.Context(), `UPDATE runs SET environment_id = $2 WHERE id = $1`, run, env.ID)
	require.NoError(t, err)

	spec := store.WorkflowWaitSpec{Kind: store.WorkflowWaitInvoke, Invoke: &store.WorkflowInvokeTarget{
		Kind: store.InvokeJob, Slug: w.jobSlug, Input: json.RawMessage(`{"to":"a"}`),
	}}
	answer := w.open(t, run, 0, waitStepOf("mail", domain.StepTypeInvoke, spec))
	require.Equal(t, store.WorkflowSaved, answer.Verdict)
	require.Len(t, answer.Steps, 1)
	assert.Equal(t, store.StepStateWaiting, answer.Steps[0].State)
	child := answer.Steps[0].ChildRunID
	require.NotEmpty(t, child, "the reply names the child before it exists")
	assert.Equal(t, 1, w.timers(t, store.TimerWorkflowInvoke))
	record(t, rec, "OpenCommit", nil, wftrace.Wait("1", "open"))

	var waitID string
	require.NoError(t, w.Pool.QueryRow(t.Context(),
		`SELECT id::text FROM workflow_run_waits WHERE run_id = $1 AND child_run_id = $2`, run, child).Scan(&waitID))
	ctx := store.PlatformContext(t.Context(), store.PlatformScheduler)
	for i, want := range []bool{true, false} {
		var start store.WorkflowChildStart
		require.NoError(t, w.q.RunInTx(ctx, func(ctx context.Context, tx *store.Queries) error {
			var err error
			start, err = tx.StartWorkflowChild(ctx, waitID, nil)
			return err
		}))
		assert.Equal(t, want, start.Started, "start %d", i+1)
		assert.False(t, start.Missing)
		assert.Equal(t, child, start.ChildRunID)
		if start.Started {
			record(t, rec, "StartKid", []any{1}, wftrace.SetKey("kids", "1", 1), wftrace.SetKey("child", "1", "running"))
		}
	}
	var (
		children    int
		parent      string
		kind        string
		environment *string
	)
	require.NoError(t, w.Pool.QueryRow(t.Context(), `
		SELECT count(*) OVER (), parent_run_id::text, kind, environment_id::text FROM runs WHERE parent_run_id = $1`, run).
		Scan(&children, &parent, &kind, &environment))
	assert.Equal(t, 1, children, "one child, also when its start is repeated")
	assert.Equal(t, run, parent)
	assert.Equal(t, "job", kind)
	require.NotNil(t, environment, "the child job run has an environment")
	assert.Equal(t, env.ID, *environment, "the child job run runs in the environment of its parent")
	ends, err := w.q.ReadWorkflowChildEnds(ctx, []store.WorkflowChildRef{{ProjectID: w.project, RunID: child}})
	require.NoError(t, err)
	assert.Empty(t, ends, "a child that has not ended tells its parent nothing")
	require.NoError(t, rec.See(wftrace.SetKey("kids", "1", 1)))
	shape.conform(t, rec)
}

// Design section 8, item 4: an event stays while an open workflow run may still take it, whatever the retention
// says; an event stored before the oldest open run of its project goes at the retention. Recorded against
// specs/workflowwait, whose Sweep may delete only an event from before the run while the run is open.
func TestConform_TheSweepKeepsEveryEventAnOpenWorkflowRunMayTake(t *testing.T) {
	w := newWorkflowWaits(t)
	shape := waitShape{kind: []string{"event"}, dur: []string{"Never"}, after: []string{"{}"}}
	rec := shape.recorder()
	day := 24 * time.Hour
	stored := func(ago time.Duration) string {
		t.Helper()
		id := newID()
		_, err := w.Pool.Exec(t.Context(), `
			INSERT INTO events (id, project_id, source_id, event_key, reaches_jobs, any_environment, received_at)
			VALUES ($1, $2, $3, 'order.paid', true, true, $4)`, id, w.project, newID(), time.Now().Add(-ago))
		require.NoError(t, err)
		return id
	}
	before := stored(45 * day)
	record(t, rec, "EventCommit", []any{1}, wftrace.Set("log", []any{1}))
	run := w.runningWorkflow(t)
	_, err := w.Pool.Exec(t.Context(), `UPDATE runs SET created_at = now() - interval '40 days' WHERE id = $1`, run)
	require.NoError(t, err)
	record(t, rec, "Create", nil, wftrace.Set("created", true))
	record(t, rec, "Claim", nil, wftrace.Run("running"))
	owed := stored(35 * day)
	record(t, rec, "EventCommit", []any{2}, wftrace.Set("log", []any{1, 2}))

	_, err = w.q.SweepRetainedEvents(t.Context(), store.NewSystemScope("workflow_wait_test"), time.Now(), 100)
	require.NoError(t, err)
	var left []string
	rows, err := w.Pool.Query(t.Context(), `SELECT id::text FROM events WHERE project_id = $1 ORDER BY received_at`, w.project)
	require.NoError(t, err)
	for rows.Next() {
		var id string
		require.NoError(t, rows.Scan(&id))
		left = append(left, id)
	}
	require.NoError(t, rows.Err())
	assert.Equal(t, []string{owed}, left, "the event before the run goes, the one the run may take stays")
	assert.NotContains(t, left, before)
	record(t, rec, "Sweep", []any{1}, wftrace.Set("swept", []any{1}))

	spec := store.WorkflowWaitSpec{Kind: store.WorkflowWaitEvent, EventKey: "order.paid"}
	answer := w.open(t, run, 0, waitStepOf("paid", domain.StepTypeWaitForEvent, spec))
	require.Equal(t, store.WorkflowSaved, answer.Verdict)
	assert.Equal(t, store.StepStateCompleted, answer.Steps[0].State, "the kept event is taken")
	record(t, rec, "OpenCommit", nil, wftrace.Wait("1", "event"), wftrace.SetKey("got", "1", 2))
	shape.conform(t, rec)
}
