//go:build integration

package pipelines_test

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/samber/lo"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil/tasks"
	"strait/internal/testutil/tracelog"
)

// eventWaitSteps is how many steps of specs/event-wait may pass between two lines of a recording: a
// delivery reads its block in the transaction that commits it, and waits for another transaction.
const eventWaitSteps = 2

func eventWaitModel() tracelog.Model {
	return tracelog.Model{
		Spec:   "../../specs/event-wait/EventWait.tla",
		Config: "../../specs/event-wait/EventWait.cfg",
		Hidden: eventWaitSteps,
	}
}

const eventWaitKey = "paid"

// eventWaitTrace records what happens to one event and three waits on its key, in the names of
// specs/event-wait. The wait 1 is of the job run b, and the waits 2 and 3 are steps of the
// pipeline run a. Every line is read from the committed rows, but for what a transaction that is still open
// has done and which steps an operator ended.
type eventWaitTrace struct {
	*timerStack

	t       *testing.T
	log     tracelog.Log
	a       *domain.PipelineRun
	b       *domain.JobRun
	eventID string
	// waits are the ids of the waits 1, 2 and 3, empty while one has no row.
	waits [3]string
	// opening is where an open transaction that writes the wait of the job run is.
	opening string
	over    []any
}

// newEventWaitTrace starts with the waits 2 and 3 open and no event.
func newEventWaitTrace(t *testing.T) *eventWaitTrace {
	t.Helper()
	w := &eventWaitTrace{timerStack: newTimerStack(t), t: t, opening: "no", over: []any{}}
	w.b = w.runningJob(t)
	// The state before a wait opened, which is where the model starts.
	w.see()
	w.a = w.run(t, waitStep("one", eventWaitKey), waitStep("two", eventWaitKey))
	rows, err := w.db.Pool.Query(w.t.Context(), `SELECT id FROM run_waits WHERE pipeline_run_id = $1 ORDER BY id`, w.a.ID)
	require.NoError(t, err)
	defer rows.Close()
	for i := 1; rows.Next(); i++ {
		require.NoError(t, rows.Scan(&w.waits[i]))
	}
	require.NoError(t, rows.Err())

	// One transaction opened both waits. Its steps are lines of their own, with what it had done by then.
	during := func(open ...any) tracelog.State {
		return lo.Assign(w.state(), tracelog.State{"open": open})
	}
	w.record(during("no", "locked", "no"), "TakeKey", 2)
	w.record(during("no", "written", "no"), "Insert", 2)
	w.record(during("no", "written", "locked"), "TakeKey", 3)
	w.record(during("no", "written", "written"), "Insert", 3)
	w.record(during("no", "waiting", "written"), "CommitOpen", 2)
	w.step("CommitOpen", 3)
	return w
}

func (w *eventWaitTrace) state() tracelog.State {
	w.t.Helper()
	open, ends := []any{w.opening, "no", "no"}, []any{0, 0, 0}
	uses := map[string]any{"a": 0, "b": 0}
	taken := map[string]int{}
	match := []any{}
	cursor := 0
	var at string
	stored := w.countRows(w.t, `SELECT count(*) FROM events WHERE event_key = $1`, eventWaitKey) == 1
	if stored {
		require.NoError(w.t, w.db.Pool.QueryRow(w.t.Context(),
			`SELECT delivery_cursor FROM events WHERE event_key = $1`, eventWaitKey).Scan(&at))
	}
	for i, id := range w.waits {
		if id == "" || w.countRows(w.t, `SELECT count(*) FROM run_waits WHERE id = $1`, id) == 0 {
			continue
		}
		var status string
		var used bool
		require.NoError(w.t, w.db.Pool.QueryRow(w.t.Context(),
			`SELECT status, matched_event_id IS NOT NULL FROM run_waits WHERE id = $1`, id).Scan(&status, &used))
		open[i] = status
		if status == "timed_out" {
			open[i] = "overdue"
		}
		if status != domain.EventTriggerStatusWaiting {
			ends[i] = 1
		}
		if used {
			run := []string{"b", "a", "a"}[i]
			taken[run]++
			uses[run] = taken[run]
		}
		if w.countRows(w.t, `SELECT count(*) FROM timers WHERE kind = 'event_match' AND subject_id = $1`, id) > 0 {
			match = append(match, i+1)
		}
		if at == id {
			cursor = i + 1
		}
	}
	return tracelog.State{
		"open": open, "ends": ends, "uses": uses, "match": match, "cursor": cursor, "over": w.over, "stored": stored,
		"due":    w.countRows(w.t, `SELECT count(*) FROM timers WHERE kind = 'event_delivery'`) > 0,
		"failed": w.countRows(w.t, `SELECT count(*) FROM timers WHERE kind = 'event_delivery' AND attempts > 0`) > 0,
	}
}

func (w *eventWaitTrace) see() {
	w.t.Helper()
	w.log.See(w.state())
}

func (w *eventWaitTrace) step(action string, params ...any) {
	w.t.Helper()
	w.record(w.state(), action, params...)
}

func (w *eventWaitTrace) record(state tracelog.State, action string, params ...any) {
	w.t.Helper()
	require.NoError(w.t, w.log.Do(action, func() (tracelog.State, error) { return state, nil }, params...))
}

func (w *eventWaitTrace) sendEvent() {
	w.t.Helper()
	w.eventID = w.send(w.t, eventWaitKey, `{"n":1}`)
	w.step("Send")
}

// openJobWait writes the wait of the job run in a transaction and leaves it open.
func (w *eventWaitTrace) openJobWait() (end func(commit bool)) {
	w.t.Helper()
	tx, err := w.db.Pool.Begin(w.t.Context())
	require.NoError(w.t, err)
	w.t.Cleanup(func() { _ = tx.Rollback(context.WithoutCancel(w.t.Context())) })
	q := store.New(tx)
	require.NoError(w.t, q.UpdateRunStatus(w.t.Context(), w.b.ID, domain.RunStateRunning, domain.RunStateWaiting, nil))
	now := time.Now()
	w.waits[0] = uuid.Must(uuid.NewV7()).String()
	require.NoError(w.t, q.CreateEventTrigger(w.t.Context(), &domain.EventTrigger{
		ID: w.waits[0], EventKey: eventWaitKey, ProjectID: w.project, SourceType: domain.EventSourceJobRun,
		JobRunID: w.b.ID, Status: domain.EventTriggerStatusWaiting, TimeoutSecs: 600, RequestedAt: now,
		ExpiresAt: now.Add(10 * time.Minute), TriggerType: domain.TriggerTypeEvent,
	}))
	w.opening = "written"
	w.step("Insert", 1)
	return func(commit bool) {
		w.t.Helper()
		w.opening = "no"
		if commit {
			require.NoError(w.t, tx.Commit(w.t.Context()))
			return
		}
		require.NoError(w.t, tx.Rollback(w.t.Context()))
	}
}

// timeOut makes the timeout of one wait pass and fires it.
func (w *eventWaitTrace) timeOut(wait int) {
	w.t.Helper()
	_, err := w.db.Pool.Exec(w.t.Context(),
		`UPDATE timers SET fire_at = now() - interval '1 second' WHERE kind = 'event_timeout' AND subject_id = $1`, w.waits[wait-1])
	require.NoError(w.t, err)
	taken, err := w.driver.FireDue(w.t.Context())
	require.NoError(w.t, err)
	require.Equal(w.t, 1, taken)
	w.step("TimeOut", wait)
}

// TestConform_EventWait holds the send, the delivery and the ends of event waits to specs/event-wait.
func TestConform_EventWait(t *testing.T) {
	t.Run("TOOL-302 a wait that opens while its event is sent is found by the delivery", func(t *testing.T) {
		w := newEventWaitTrace(t)
		end := w.openJobWait()
		w.sendEvent()
		g := tasks.New(t)
		var err error
		g.Go(func() { _, err = w.driver.FireDue(w.t.Context()) })
		w.waitForLockWaiters(t, 1)
		w.see()
		end(true)
		g.Wait()
		require.NoError(t, err)
		w.step("CommitBlock")
		tracelog.Conform(t, &w.log, eventWaitModel())

		// The same run with a delivery that did not see the new wait.
		tracelog.Refused(t, w.log.WithLast(1, func(state tracelog.State) {
			state["open"], state["ends"] = []any{"waiting", "received", "waiting"}, []any{0, 1, 0}
			state["uses"] = map[string]any{"a": 1, "b": 0}
		}), eventWaitModel())
	})

	t.Run("TOOL-302 a wait opened after the delivery finds the event itself, also after one that died", func(t *testing.T) {
		w := newEventWaitTrace(t)
		w.sendEvent()
		w.fire(t, store.TimerEventDelivery)
		w.step("CommitBlock")

		w.openJobWait()(false)
		w.step("AbortOpen", 1)
		w.openJobWait()(true)
		w.step("CommitOpen", 1)
		w.fire(t, store.TimerEventMatch)
		w.step("FireMatch", 1)
		w.timeOut(3)
		tracelog.Conform(t, &w.log, eventWaitModel())
	})

	t.Run("TOOL-302 an operator ends a wait that a delivery has read, and the other wait takes the event", func(t *testing.T) {
		w := newEventWaitTrace(t)
		w.sendEvent()
		step := w.stepOfWait(2)
		g := tasks.New(t)
		var skipErr, fireErr error
		release := w.holdRun(w.a.ID)
		g.Go(func() { skipErr = w.callback.SkipStep(w.t.Context(), w.a.ID, step, "not needed", "") })
		w.waitForLockWaiters(t, 1)
		g.Go(func() { _, fireErr = w.driver.FireDue(w.t.Context()) })
		w.waitForLockWaiters(t, 2)
		release()
		g.Wait()
		require.NoError(t, skipErr)
		require.NoError(t, fireErr)
		w.over = []any{2}
		w.step("CommitBlock")
		tracelog.Conform(t, &w.log, eventWaitModel())

		// The same run with the event given to the step the operator ended.
		tracelog.Refused(t, w.log.WithLast(1, func(state tracelog.State) {
			state["open"], state["ends"] = []any{"no", "received", "waiting"}, []any{0, 1, 0}
		}), eventWaitModel())
	})

	t.Run("TOOL-302 a delivery that dies before its commit is done again", func(t *testing.T) {
		w := newEventWaitTrace(t)
		w.sendEvent()
		release := w.holdRun(w.a.ID)
		dying, kill := context.WithCancel(w.t.Context())
		defer kill()
		g := tasks.New(t)
		var err error
		g.Go(func() { _, err = w.driver.FireDue(dying) })
		w.waitForLockWaiters(t, 1)
		kill()
		g.Wait()
		require.Error(t, err)
		release()
		w.step("KillDelivery")
		w.fire(t, store.TimerEventDelivery)
		w.step("CommitBlock")
		tracelog.Conform(t, &w.log, eventWaitModel())
	})

	t.Run("TOOL-302 a delivery that a run refuses gives each wait a timer of its own", func(t *testing.T) {
		w := newEventWaitTrace(t)
		w.openJobWait()(true)
		w.step("CommitOpen", 1)
		w.sendEvent()
		allow := w.refuseEndOf(w.waits[0])
		w.fire(t, store.TimerEventDelivery)
		w.step("KillDelivery")
		w.fire(t, store.TimerEventDelivery)
		w.step("CommitBlock")
		allow()
		w.fire(t, store.TimerEventMatch)
		w.step("FireMatch", 3)
		tracelog.Conform(t, &w.log, eventWaitModel())
	})

	t.Run("TOOL-302 a timeout takes the stored event, and the next one finds it used", func(t *testing.T) {
		w := newEventWaitTrace(t)
		w.sendEvent()
		_, err := w.db.Pool.Exec(w.t.Context(), `UPDATE timers SET fire_at = now() + interval '1 hour' WHERE kind = 'event_delivery'`)
		require.NoError(t, err)
		w.timeOut(2)
		w.fire(t, store.TimerEventDelivery)
		w.step("CommitBlock")
		w.timeOut(3)
		tracelog.Conform(t, &w.log, eventWaitModel())
	})
}

// stepOfWait is the ref of the step that has the wait.
func (w *eventWaitTrace) stepOfWait(wait int) (ref string) {
	w.t.Helper()
	require.NoError(w.t, w.db.Pool.QueryRow(w.t.Context(), `
		SELECT s.step_ref FROM pipeline_step_runs s JOIN run_waits w ON w.pipeline_step_run_id = s.id WHERE w.id = $1`,
		w.waits[wait-1]).Scan(&ref))
	return ref
}

// holdRun locks the row of a run until release.
func (w *eventWaitTrace) holdRun(runID string) (release func()) {
	w.t.Helper()
	tx, err := w.db.Pool.Begin(w.t.Context())
	require.NoError(w.t, err)
	release = func() { _ = tx.Rollback(context.WithoutCancel(w.t.Context())) }
	w.t.Cleanup(release)
	_, err = tx.Exec(w.t.Context(), `SELECT 1 FROM runs WHERE id = $1 FOR UPDATE`, runID)
	require.NoError(w.t, err)
	return release
}

// refuseEndOf makes the database refuse every event for the wait until allow.
func (w *eventWaitTrace) refuseEndOf(waitID string) (allow func()) {
	w.t.Helper()
	allow = func() {
		_, err := w.db.Pool.Exec(context.WithoutCancel(w.t.Context()),
			`DROP TRIGGER IF EXISTS refuse_wait ON run_waits; DROP FUNCTION IF EXISTS refuse_wait()`)
		require.NoError(w.t, err)
	}
	w.t.Cleanup(allow)
	_, err := w.db.Pool.Exec(w.t.Context(), `
		CREATE FUNCTION refuse_wait() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'refused'; END $$;
		CREATE TRIGGER refuse_wait BEFORE UPDATE ON run_waits FOR EACH ROW
		WHEN (NEW.status = 'received' AND NEW.id = '`+waitID+`') EXECUTE FUNCTION refuse_wait()`)
	require.NoError(w.t, err)
	return allow
}
