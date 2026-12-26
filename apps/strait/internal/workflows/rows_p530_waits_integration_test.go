//go:build integration

package workflows_test

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/eventfilter"
	"strait/internal/store"
	"strait/internal/workflows"
)

func sleepStep(name string, spec store.WorkflowWaitSpec) store.WorkflowWaitStep {
	step := store.WorkflowWaitStep{Key: domain.StepKey("", name, 0), Name: name, Type: string(domain.StepTypeSleep), Waits: []store.WorkflowWaitSpec{spec}}
	if spec.Until != nil {
		step.Type = string(domain.StepTypeSleepUntil)
	}
	return step
}

func eventStep(name, key string, timeout time.Duration, filter json.RawMessage) store.WorkflowWaitStep {
	return store.WorkflowWaitStep{
		Key: domain.StepKey("", name, 0), Name: name, Type: string(domain.StepTypeWaitForEvent),
		Waits: []store.WorkflowWaitSpec{{Kind: store.WorkflowWaitEvent, EventKey: key, Timeout: timeout, Filter: filter}},
	}
}

func (s *selectDB) invokeStep(name string) store.WorkflowWaitStep {
	return store.WorkflowWaitStep{
		Key: domain.StepKey("", name, 0), Name: name, Type: string(domain.StepTypeInvoke),
		Waits: []store.WorkflowWaitSpec{{Kind: store.WorkflowWaitInvoke, Invoke: &store.WorkflowInvokeTarget{
			Kind: store.InvokeJob, Slug: s.jobSlug, Input: json.RawMessage(`{"n":1}`),
		}}},
	}
}

// opened opens one wait step in a new run, as the end of a call that is blocked on it does: the run waits.
func (s *selectDB) opened(t *testing.T, step store.WorkflowWaitStep) (run string, saved store.WorkflowSavedStep) {
	t.Helper()
	run = s.run(t)
	saved = s.open(t, run, 0, step)
	if saved.State == store.StepStateWaiting {
		s.waitOn(t, run)
	}
	return run, saved
}

// waitRow is a wait of a run as the table holds it.
type p530Wait struct {
	state  string
	opened time.Time
	due    *time.Time
}

func (s *selectDB) waits(t *testing.T, run string) []p530Wait {
	t.Helper()
	rows, err := s.pool.Query(t.Context(), `SELECT state, opened_at, due_at FROM workflow_run_waits WHERE run_id = $1 ORDER BY opened_at`, run)
	require.NoError(t, err)
	defer rows.Close()
	var out []p530Wait
	for rows.Next() {
		var w p530Wait
		require.NoError(t, rows.Scan(&w.state, &w.opened, &w.due))
		out = append(out, w)
	}
	require.NoError(t, rows.Err())
	return out
}

// dueNow makes the open wait of the run due now, with its timer, as the clock reaching it would.
func (s *selectDB) dueNow(t *testing.T, run string) {
	t.Helper()
	_, err := s.pool.Exec(t.Context(), `
		WITH w AS (
			UPDATE workflow_run_waits SET due_at = now() - interval '1 second' WHERE run_id = $1 AND state = 'open'
			RETURNING id
		)
		UPDATE timers SET fire_at = now() - interval '1 second'
		WHERE kind = 'workflow_wait' AND subject_id IN (SELECT id::text FROM w)`, run)
	require.NoError(t, err)
}

func (s *selectDB) endRun(t *testing.T, run string, from, to domain.RunStateName) {
	t.Helper()
	results, err := s.q.MoveRuns(store.PlatformContext(t.Context(), store.PlatformScheduler), []store.RunMove{{
		RunID: run, From: from, To: to, Fields: store.RunFields{FinishedAt: store.WriteTime(time.Now()), Error: store.WriteValue("run " + string(to))},
	}})
	require.NoError(t, err)
	require.NoError(t, results[0])
}

func (s *selectDB) timerFor(t *testing.T, run string) (count int, fireAt time.Time) {
	t.Helper()
	require.NoError(t, s.pool.QueryRow(t.Context(), `
		SELECT count(*), COALESCE(max(t.fire_at), 'epoch') FROM timers t
		JOIN workflow_run_waits w ON t.kind = 'workflow_wait' AND t.subject_id = w.id::text WHERE w.run_id = $1`, run).Scan(&count, &fireAt))
	return count, fireAt
}

// WFL-061: a sleep of a day opens a waiting step with a wake time and puts the run to wait, with no call and no
// attempt open; at the wake the step completes and the run is queued to go on from the journal.
func TestWFL061_ASleepOfADayWaitsWithNothingHeldAndWakesTheRun(t *testing.T) {
	s := newSelectDB(t, "workflows-p530-sleep")
	run := s.run(t)
	saved := s.open(t, run, 0, sleepStep("pause", store.WorkflowWaitSpec{Kind: store.WorkflowWaitSleep, Sleep: 24 * time.Hour}))
	assert.Equal(t, store.StepStateWaiting, saved.State)
	scope, err := store.NewProjectScope(s.project)
	require.NoError(t, err)
	move, err := s.q.EndWorkflowCall(t.Context(), scope, store.WorkflowCallEnd{RunID: run, Attempt: 1, Claim: 1},
		func(store.WorkflowCallState) store.WorkflowCallMove {
			return store.WorkflowCallMove{To: domain.RunStateWaiting}
		})
	require.NoError(t, err)
	require.Equal(t, domain.RunStateWaiting, move.To)
	state, _ := s.runRow(t, run)
	assert.Equal(t, string(domain.RunStateWaiting), state)
	var claim int64
	require.NoError(t, s.pool.QueryRow(t.Context(), `SELECT claim_generation FROM run_attempts WHERE run_id = $1 AND outcome IS NULL`, run).Scan(&claim))
	assert.Greater(t, claim, int64(1), "the call gave up its claim: nothing holds the run while it sleeps, and a late save is refused")
	waits := s.waits(t, run)
	require.Len(t, waits, 1)
	require.NotNil(t, waits[0].due)
	assert.WithinDuration(t, waits[0].opened.Add(24*time.Hour), *waits[0].due, time.Second, "wake_at is a day after the open")
	assert.Equal(t, store.StepStateWaiting, s.decisionOf(t, run, "pause").State)

	s.dueNow(t, run)
	s.fire(t)
	state, _ = s.runRow(t, run)
	assert.Equal(t, string(domain.RunStateQueued), state, "at the wake the run goes back to the queue")
	assert.Equal(t, store.StepStateCompleted, s.decisionOf(t, run, "pause").State)
	assert.Equal(t, store.WorkflowWaitResolved, s.waits(t, run)[0].state)
}

// WFL-062: a sleep of five seconds is a saved wake too: a wait row and a timer in the database, not a timer in the
// process.
func TestWFL062_AShortSleepIsASavedWakeNotAnInProcessTimer(t *testing.T) {
	s := newSelectDB(t, "workflows-p530-short-sleep")
	run, saved := s.opened(t, sleepStep("pause", store.WorkflowWaitSpec{Kind: store.WorkflowWaitSleep, Sleep: 5 * time.Second}))
	assert.Equal(t, store.StepStateWaiting, saved.State)
	waits := s.waits(t, run)
	require.Len(t, waits, 1)
	require.NotNil(t, waits[0].due)
	assert.WithinDuration(t, waits[0].opened.Add(5*time.Second), *waits[0].due, time.Second)
	count, fireAt := s.timerFor(t, run)
	assert.Equal(t, 1, count, "one timer row holds the wake")
	assert.WithinDuration(t, *waits[0].due, fireAt, time.Second)
}

// WFL-063: a sleep of zero is met at once (WFL-Q8): the step is completed in the save, with no wait row and no
// timer, and the run does not sleep.
func TestWFL063_ASleepOfZeroIsMetAtOnceWithNoWait(t *testing.T) {
	s := newSelectDB(t, "workflows-p530-zero-sleep")
	run, saved := s.opened(t, sleepStep("pause", store.WorkflowWaitSpec{Kind: store.WorkflowWaitSleep, Sleep: 0}))
	assert.Equal(t, store.StepStateCompleted, saved.State)
	assert.Empty(t, s.waits(t, run), "no wait row")
	count, _ := s.timerFor(t, run)
	assert.Zero(t, count, "no timer")
	state, _ := s.runRow(t, run)
	assert.Equal(t, string(domain.RunStateRunning), state)
	assert.Equal(t, store.StepStateCompleted, s.decisionOf(t, run, "pause").State)
}

// WFL-064: a sleep over the longest one (30 days) is saved failed with strait.wait_too_long, which the code can
// catch, and opens no wait.
func TestWFL064_ASleepOverTheCapIsSavedFailedWithWaitTooLong(t *testing.T) {
	s := newSelectDB(t, "workflows-p530-long-sleep")
	run, saved := s.opened(t, sleepStep("pause", store.WorkflowWaitSpec{Kind: store.WorkflowWaitSleep, TooLong: true}))
	assert.Equal(t, store.StepStateFailed, saved.State)
	row := s.decisionOf(t, run, "pause")
	assert.Equal(t, store.StepStateFailed, row.State)
	var body struct {
		Type string `json:"type"`
	}
	require.NoError(t, json.Unmarshal(row.Error, &body))
	assert.Equal(t, store.ErrorTypeWaitTooLong, body.Type)
	assert.Empty(t, s.waits(t, run))
}

// WFL-065: sleepUntil an instant two hours away waits until that instant, not two hours after each replay: a replay
// of the save finds the saved row and moves nothing.
func TestWFL065_ASleepUntilKeepsItsAbsoluteInstantAcrossReplays(t *testing.T) {
	s := newSelectDB(t, "workflows-p530-sleep-until")
	until := time.Now().Add(2 * time.Hour).UTC().Truncate(time.Millisecond)
	step := sleepStep("pause", store.WorkflowWaitSpec{Kind: store.WorkflowWaitSleep, Until: &until})
	run := s.run(t)
	saved := s.open(t, run, 0, step)
	assert.Equal(t, store.StepStateWaiting, saved.State)
	waits := s.waits(t, run)
	require.Len(t, waits, 1)
	require.NotNil(t, waits[0].due)
	assert.WithinDuration(t, until, *waits[0].due, time.Millisecond, "the wake is the instant")

	time.Sleep(1100 * time.Millisecond)
	// The replay sends the same step with the instant as it was: later by the clock, the instant is the same.
	again := s.open(t, run, -1, step)
	assert.False(t, again.Fresh)
	after := s.waits(t, run)
	require.Len(t, after, 1)
	assert.True(t, after[0].due.Equal(*waits[0].due), "the due time did not move: %s then %s", waits[0].due, after[0].due)
}

// WFL-067: the wake time is computed once, at the first save: a save sent again (the reply was lost) reads the saved
// row, opens nothing twice and leaves the due time and the timer as they were.
func TestWFL067_ARetriedSaveOfASleepDoesNotMoveItsWakeTime(t *testing.T) {
	s := newSelectDB(t, "workflows-p530-sleep-retry")
	step := sleepStep("pause", store.WorkflowWaitSpec{Kind: store.WorkflowWaitSleep, Sleep: time.Hour})
	run := s.run(t)
	s.open(t, run, 0, step)
	before := s.waits(t, run)
	_, fireBefore := s.timerFor(t, run)

	time.Sleep(1100 * time.Millisecond)
	again := s.open(t, run, -1, step)
	assert.False(t, again.Fresh, "the retried save reads the saved row")
	after := s.waits(t, run)
	require.Len(t, after, 1)
	assert.True(t, before[0].due.Equal(*after[0].due), "due_at before %s and after %s the retry", before[0].due, after[0].due)
	count, fireAfter := s.timerFor(t, run)
	assert.Equal(t, 1, count)
	assert.True(t, fireBefore.Equal(fireAfter), "the timer did not move")
}

// WFL-070: the wake time arrives while the run is paused: the wait is resolved and its row is written, but no call
// goes out: the run stays paused (resume is WFL-100).
func TestWFL070_AWakeThatArrivesWhilePausedIsRecordedAndStartsNoCall(t *testing.T) {
	s := newSelectDB(t, "workflows-p530-paused-wake")
	run, _ := s.opened(t, sleepStep("pause", store.WorkflowWaitSpec{Kind: store.WorkflowWaitSleep, Sleep: time.Hour}))
	scope, err := store.NewProjectScope(s.project)
	require.NoError(t, err)
	paused, err := s.q.PauseWorkflowRun(t.Context(), scope, run)
	require.NoError(t, err)
	require.Equal(t, domain.RunStatePaused, paused.To)

	s.dueNow(t, run)
	s.fire(t)
	state, _ := s.runRow(t, run)
	assert.Equal(t, string(domain.RunStatePaused), state, "a paused run is not woken")
	assert.Equal(t, store.WorkflowWaitResolved, s.waits(t, run)[0].state, "the wake is recorded")
	assert.Equal(t, store.StepStateCompleted, s.decisionOf(t, run, "pause").State)
}

// WFL-071: cancel while the run sleeps: the run is canceled at once and its wait is closed canceled; the wake that
// arrives later is ignored.
func TestWFL071_CancelWhileSleepingClosesTheWaitAndTheWakeIsIgnored(t *testing.T) {
	s := newSelectDB(t, "workflows-p530-cancel-sleep")
	run, _ := s.opened(t, sleepStep("pause", store.WorkflowWaitSpec{Kind: store.WorkflowWaitSleep, Sleep: time.Hour}))
	s.endRun(t, run, domain.RunStateWaiting, domain.RunStateCanceled)
	state, _ := s.runRow(t, run)
	assert.Equal(t, string(domain.RunStateCanceled), state)
	assert.Equal(t, store.WorkflowWaitCanceled, s.waits(t, run)[0].state, "the wait closes with the run")

	s.dueNow(t, run) // no open wait is left, so the timer is already gone or due: either way it must do nothing
	_, err := s.pool.Exec(t.Context(), `UPDATE timers SET fire_at = now() - interval '1 second' WHERE kind = 'workflow_wait'`)
	require.NoError(t, err)
	s.fire(t)
	state, _ = s.runRow(t, run)
	assert.Equal(t, string(domain.RunStateCanceled), state, "the late wake changes nothing")
	assert.Equal(t, store.WorkflowWaitCanceled, s.waits(t, run)[0].state)
}

// WFL-072: the run timeout comes before the wake time: the run ends timed_out and its sleep is closed; the wake that
// arrives later is ignored.
func TestWFL072_ARunTimeoutBeforeTheWakeClosesTheSleep(t *testing.T) {
	s := newSelectDB(t, "workflows-p530-timeout-sleep")
	run, _ := s.opened(t, sleepStep("pause", store.WorkflowWaitSpec{Kind: store.WorkflowWaitSleep, Sleep: 48 * time.Hour}))
	s.endRun(t, run, domain.RunStateWaiting, domain.RunStateTimedOut)
	state, _ := s.runRow(t, run)
	assert.Equal(t, string(domain.RunStateTimedOut), state)
	assert.Equal(t, store.WorkflowWaitCanceled, s.waits(t, run)[0].state, "the sleep is closed")
	_, err := s.pool.Exec(t.Context(), `UPDATE timers SET fire_at = now() - interval '1 second' WHERE kind = 'workflow_wait'`)
	require.NoError(t, err)
	s.fire(t)
	state, _ = s.runRow(t, run)
	assert.Equal(t, string(domain.RunStateTimedOut), state)
}

// WFL-074: a matching event arrives while the run waits: its payload is saved as the result of the step, the wait
// is resolved, and the run goes from waiting to queued to continue with it.
func TestWFL074_AMatchingEventIsSavedInTheJournalAndWakesTheRun(t *testing.T) {
	s := newSelectDB(t, "workflows-p530-event-match")
	run, saved := s.opened(t, eventStep("shipped", "order.shipped:1", time.Hour, nil))
	require.Equal(t, store.StepStateWaiting, saved.State)
	state, _ := s.runRow(t, run)
	require.Equal(t, string(domain.RunStateWaiting), state)

	s.sendEvent(t, "order.shipped:1", `{"carrier":"ups"}`)
	s.fire(t)
	row := s.decisionOf(t, run, "shipped")
	assert.Equal(t, store.StepStateCompleted, row.State)
	assert.JSONEq(t, `{"carrier":"ups"}`, string(row.Result), "the payload is the result of the step")
	state, _ = s.runRow(t, run)
	assert.Equal(t, string(domain.RunStateQueued), state)
	assert.Equal(t, store.WorkflowWaitResolved, s.waits(t, run)[0].state)
}

// WFL-075: no event arrives before the step timeout: the step completes with the result null, the row is marked
// timed out, and the wait ends expired (WFL-Q9).
func TestWFL075_AnEventWaitThatTimesOutCompletesWithNullAndEndsExpired(t *testing.T) {
	s := newSelectDB(t, "workflows-p530-event-timeout")
	run, _ := s.opened(t, eventStep("shipped", "order.shipped:2", time.Hour, nil))
	s.dueNow(t, run)
	s.fire(t)
	row := s.decisionOf(t, run, "shipped")
	assert.Equal(t, store.StepStateCompleted, row.State)
	assert.JSONEq(t, `null`, string(row.Result))
	assert.True(t, row.TimedOut, "timed_out is a flag on the step row")
	assert.Equal(t, store.WorkflowWaitExpired, s.waits(t, run)[0].state)
	state, _ := s.runRow(t, run)
	assert.Equal(t, string(domain.RunStateQueued), state)
}

// WFL-079: a second run opens a wait on a key that is already open (WFL-Q10, decided: allowed): both wait, and one
// event wakes both.
func TestWFL079_TwoRunsMayWaitOnOneKeyAndOneEventWakesBoth(t *testing.T) {
	s := newSelectDB(t, "workflows-p530-event-fanout")
	first, _ := s.opened(t, eventStep("shipped", "order.shipped:3", time.Hour, nil))
	second, saved := s.opened(t, eventStep("shipped", "order.shipped:3", time.Hour, nil))
	assert.Equal(t, store.StepStateWaiting, saved.State, "the second wait opens, it is not refused")
	assert.Equal(t, store.WorkflowWaitOpen, s.waits(t, first)[0].state)
	assert.Equal(t, store.WorkflowWaitOpen, s.waits(t, second)[0].state)

	s.sendEvent(t, "order.shipped:3", `{"n":1}`)
	s.fire(t)
	for _, run := range []string{first, second} {
		assert.Equal(t, store.StepStateCompleted, s.decisionOf(t, run, "shipped").State)
		state, _ := s.runRow(t, run)
		assert.Equal(t, string(domain.RunStateQueued), state)
	}
}

// WFL-080: an event whose payload does not match the filter leaves the run waiting, and the event is stored once;
// a matching one then wakes it.
func TestWFL080_AFilterMissKeepsTheWaitOpenAndStoresTheEventOnce(t *testing.T) {
	s := newSelectDB(t, "workflows-p530-event-filter")
	run, _ := s.opened(t, eventStep("paid", "order.paid", time.Hour, json.RawMessage(`{"eq":[["order","a"]]}`)))

	timers := workflows.NewWaitTimers(s.q, eventfilter.Eval, nil)
	fire := func() {
		for {
			taken, err := timers.FireTaken(t.Context(), func(ctx context.Context, q *store.Queries) ([]store.Timer, error) {
				return q.TakeDueTimers(ctx, timers.TimerKinds(), 100)
			})
			require.NoError(t, err)
			if len(taken) == 0 {
				return
			}
		}
	}
	s.sendEvent(t, "order.paid", `{"order":"b"}`)
	fire()
	assert.Equal(t, store.StepStateWaiting, s.decisionOf(t, run, "paid").State, "the miss changes nothing")
	assert.Equal(t, store.WorkflowWaitOpen, s.waits(t, run)[0].state)
	state, _ := s.runRow(t, run)
	assert.Equal(t, string(domain.RunStateWaiting), state)
	var stored int
	require.NoError(t, s.pool.QueryRow(t.Context(), `SELECT count(*) FROM events WHERE project_id = $1 AND event_key = 'order.paid'`, s.project).Scan(&stored))
	assert.Equal(t, 1, stored, "the event is stored once")

	s.sendEvent(t, "order.paid", `{"order":"a"}`)
	fire()
	row := s.decisionOf(t, run, "paid")
	assert.Equal(t, store.StepStateCompleted, row.State)
	assert.JSONEq(t, `{"order":"a"}`, string(row.Result))
}

// WFL-081: the same event sent twice to an event key is two stored events, as events sent to a key carry no dedupe
// key; the wait takes the oldest once, and the second one changes neither the journal nor the run.
func TestWFL081_AnEventSentTwiceIsStoredTwiceAndTheWaitTakesOne(t *testing.T) {
	s := newSelectDB(t, "workflows-p530-event-twice")
	run, _ := s.opened(t, eventStep("shipped", "order.shipped:4", time.Hour, nil))
	s.sendEvent(t, "order.shipped:4", `{"same":true}`)
	s.sendEvent(t, "order.shipped:4", `{"same":true}`)
	s.fire(t)
	row := s.decisionOf(t, run, "shipped")
	assert.Equal(t, store.StepStateCompleted, row.State)
	assert.JSONEq(t, `{"same":true}`, string(row.Result))
	var stored, steps int
	require.NoError(t, s.pool.QueryRow(t.Context(), `SELECT count(*) FROM events WHERE project_id = $1 AND event_key = 'order.shipped:4'`, s.project).Scan(&stored))
	require.NoError(t, s.pool.QueryRow(t.Context(), `SELECT count(*) FROM workflow_run_steps WHERE run_id = $1`, run).Scan(&steps))
	assert.Equal(t, 2, stored, "two sends are two stored events")
	assert.Equal(t, 1, steps, "one journal row")
	_, queued := s.runRow(t, run)
	s.fire(t)
	_, again := s.runRow(t, run)
	assert.Equal(t, queued, again, "the repeat does not move the run")
}

// WFL-083: an event with the same key in project B does not wake the wait of project A.
func TestWFL083_AnEventOfAnotherProjectDoesNotWakeTheWait(t *testing.T) {
	s := newSelectDB(t, "workflows-p530-event-tenant")
	run, _ := s.opened(t, eventStep("shipped", "order.shipped:5", time.Hour, nil))

	other := uuid.NewString()
	require.NoError(t, s.q.CreateProject(t.Context(), &domain.Project{ID: other, OrgID: "org-other", Name: "other"}))
	scope, err := store.NewProjectScope(other)
	require.NoError(t, err)
	require.NoError(t, s.q.SendKeyEvent(t.Context(), scope, &domain.KeyEvent{
		EventKey: "order.shipped:5", Payload: json.RawMessage(`{"from":"b"}`), Reach: domain.EventReach{AnyEnvironment: true, Jobs: true},
	}))
	s.fire(t)
	assert.Equal(t, store.WorkflowWaitOpen, s.waits(t, run)[0].state, "the wait of project A did not wake")
	assert.Equal(t, store.StepStateWaiting, s.decisionOf(t, run, "shipped").State)
	state, _ := s.runRow(t, run)
	assert.Equal(t, string(domain.RunStateWaiting), state)

	s.sendEvent(t, "order.shipped:5", `{"from":"a"}`)
	s.fire(t)
	assert.JSONEq(t, `{"from":"a"}`, string(s.decisionOf(t, run, "shipped").Result), "an event of its own project wakes it")
}

// WFL-085: cancel while the run waits for an event: the run is canceled at once, the wait is closed canceled, and a
// matching event that comes later does nothing.
func TestWFL085_CancelWhileWaitingForAnEventClosesTheWaitAndALaterEventDoesNothing(t *testing.T) {
	s := newSelectDB(t, "workflows-p530-cancel-event")
	run, _ := s.opened(t, eventStep("shipped", "order.shipped:6", time.Hour, nil))
	s.endRun(t, run, domain.RunStateWaiting, domain.RunStateCanceled)
	assert.Equal(t, store.WorkflowWaitCanceled, s.waits(t, run)[0].state)

	s.sendEvent(t, "order.shipped:6", `{"late":true}`)
	s.fire(t)
	state, _ := s.runRow(t, run)
	assert.Equal(t, string(domain.RunStateCanceled), state)
	assert.Equal(t, store.WorkflowWaitCanceled, s.waits(t, run)[0].state)
	assert.Equal(t, store.StepStateWaiting, s.decisionOf(t, run, "shipped").State, "the journal is not changed by the late event")
}

// WFL-088: an invoke of a job starts a child with parent_run_id and triggered_by spawn, with no parent_step_id (the
// step is linked by child_run_id on its wait); its result is saved in the journal row of the step.
func TestWFL088_AnInvokeOfAJobStartsAChildAndItsResultIsSavedInTheRow(t *testing.T) {
	s := newSelectDB(t, "workflows-p530-invoke")
	run, saved := s.opened(t, s.invokeStep("child"))
	require.Equal(t, store.StepStateWaiting, saved.State)
	s.fire(t)
	child := s.finishChild(t, run, domain.RunStateCompleted, `{"sent":3}`)

	var parent, triggeredBy string
	require.NoError(t, s.pool.QueryRow(t.Context(),
		`SELECT parent_run_id::text, triggered_by FROM runs WHERE id = $1`, child).Scan(&parent, &triggeredBy))
	assert.Equal(t, run, parent)
	assert.Equal(t, "spawn", triggeredBy)
	var stepColumns int
	require.NoError(t, s.pool.QueryRow(t.Context(),
		`SELECT count(*) FROM information_schema.columns WHERE table_name = 'runs' AND column_name = 'parent_step_id'`).Scan(&stepColumns))
	assert.Zero(t, stepColumns, "a child has no parent_step_id: the step is linked by child_run_id on its wait")
	var linked string
	require.NoError(t, s.pool.QueryRow(t.Context(), `SELECT child_run_id::text FROM workflow_run_waits WHERE run_id = $1`, run).Scan(&linked))
	assert.Equal(t, child, linked)

	s.fire(t)
	row := s.decisionOf(t, run, "child")
	assert.Equal(t, store.StepStateCompleted, row.State)
	assert.JSONEq(t, `{"sent":3}`, string(row.Result), "the child result is in the journal row")
}

// WFL-092: the parent is canceled while its child runs: the parent is canceled at once and the child is canceled
// too, by the timer the end of the parent wrote.
func TestWFL092_CancelOfTheParentWhileTheChildRunsCancelsTheChild(t *testing.T) {
	s := newSelectDB(t, "workflows-p530-cancel-parent")
	run, _ := s.opened(t, s.invokeStep("child"))
	s.fire(t)
	var child string
	require.NoError(t, s.pool.QueryRow(t.Context(), `SELECT child_run_id::text FROM workflow_run_waits WHERE run_id = $1`, run).Scan(&child))
	childState, _ := s.runRow(t, child)
	require.NotEqual(t, string(domain.RunStateCanceled), childState)

	s.endRun(t, run, domain.RunStateWaiting, domain.RunStateCanceled)
	state, _ := s.runRow(t, run)
	assert.Equal(t, string(domain.RunStateCanceled), state, "the parent is canceled at once")

	cancels := workflows.NewChildCancels(s.q, nil)
	for {
		taken, err := cancels.FireTaken(t.Context(), func(ctx context.Context, q *store.Queries) ([]store.Timer, error) {
			return q.TakeDueTimers(ctx, cancels.TimerKinds(), 100)
		})
		require.NoError(t, err)
		if len(taken) == 0 {
			break
		}
	}
	childState, _ = s.runRow(t, child)
	assert.Equal(t, string(domain.RunStateCanceled), childState, "the child is canceled with its parent")
}
