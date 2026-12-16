//go:build integration

package workflows_test

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil/tracelog/wftrace"
)

// sendEvent stores an event on the key for every job waiter of the project and returns its id.
func (s *selectDB) sendEvent(t *testing.T, key, payload string) string {
	t.Helper()
	scope, err := store.NewProjectScope(s.project)
	require.NoError(t, err)
	event := &domain.KeyEvent{
		EventKey: key, Payload: json.RawMessage(payload), Reach: domain.EventReach{AnyEnvironment: true, Jobs: true},
	}
	require.NoError(t, s.q.SendKeyEvent(t.Context(), scope, event))
	require.NotEmpty(t, event.ID)
	return event.ID
}

// waitOn ends the call of a run that is blocked on its waits, as the end of the call does: the run waits.
func (s *selectDB) waitOn(t *testing.T, run string) {
	t.Helper()
	results, err := s.q.MoveRuns(store.PlatformContext(t.Context(), store.PlatformScheduler), []store.RunMove{{
		RunID: run, From: domain.RunStateRunning, To: domain.RunStateWaiting, Claim: 1,
	}})
	require.NoError(t, err)
	require.NoError(t, results[0])
}

// runRow is the state of a run and the time it was last queued.
func (s *selectDB) runRow(t *testing.T, run string) (state string, queuedAt time.Time) {
	t.Helper()
	require.NoError(t, s.pool.QueryRow(t.Context(), `SELECT state, queued_at FROM runs WHERE id = $1`, run).Scan(&state, &queuedAt))
	return state, queuedAt
}

// WFL-082: two different events for one wait are stored before the timers of workflow waits look at them, so one
// batch sees both. The first one saved is the result, the journal holds its payload alone, and the second is
// stored and changes nothing: not the row, not the run. Recorded against specs/workflowwait: one event wait, two
// events committed while the run waits, and the match of the oldest.
func TestConform_WFL082_TwoEventsForOneWaitTheFirstSavedWins(t *testing.T) {
	s := newSelectDB(t, "workflows-wait-for-event")
	shape := waitShape{kind: []string{"event"}, dur: []string{"Never"}, after: []string{"{}"}}
	rec := wftrace.New(wftrace.Vars{}, shape.start()...)
	key := "order.shipped"

	run := s.run(t)
	require.NoError(t, rec.Record("Create", nil, wftrace.Set("created", true)))
	require.NoError(t, rec.Record("Claim", nil, wftrace.Run("running")))
	saved := s.open(t, run, 0, store.WorkflowWaitStep{
		Key: domain.StepKey("", "shipped", 0), Name: "shipped", Type: string(domain.StepTypeWaitForEvent),
		Waits: []store.WorkflowWaitSpec{{Kind: store.WorkflowWaitEvent, EventKey: key}},
	})
	require.Equal(t, store.StepStateWaiting, saved.State)
	require.NoError(t, rec.Record("OpenCommit", nil, wftrace.Wait("1", "open")))
	s.waitOn(t, run)
	require.NoError(t, rec.Record("Suspend", nil, wftrace.Run("waiting")))

	first := s.sendEvent(t, key, `{"carrier":"ups"}`)
	require.NoError(t, rec.Record("EventCommit", []any{1}, wftrace.Set("log", []any{1})))
	second := s.sendEvent(t, key, `{"carrier":"fedex"}`)
	require.NoError(t, rec.Record("EventCommit", []any{2}, wftrace.Set("log", []any{1, 2})))
	require.NotEqual(t, first, second)

	s.fire(t)
	require.NoError(t, rec.Record("Match", []any{1}, wftrace.Wait("1", "event"), wftrace.SetKey("got", "1", 1),
		wftrace.Run("queued")))

	row := s.decisionOf(t, run, "shipped")
	assert.Equal(t, store.StepStateCompleted, row.State)
	assert.JSONEq(t, `{"carrier":"ups"}`, string(row.Result), "the first event saved is the result")
	assert.Nil(t, row.ResultRef)
	var waits, resolved int
	var matched string
	require.NoError(t, s.pool.QueryRow(t.Context(), `
		SELECT count(*), count(*) FILTER (WHERE state = 'resolved'), COALESCE(max(matched_event_id::text), '')
		FROM workflow_run_waits WHERE run_id = $1`, run).Scan(&waits, &resolved, &matched))
	assert.Equal(t, 1, waits)
	assert.Equal(t, 1, resolved)
	assert.Equal(t, first, matched, "the wait took the first event")
	var steps int
	require.NoError(t, s.pool.QueryRow(t.Context(),
		`SELECT count(*) FROM workflow_run_steps WHERE run_id = $1`, run).Scan(&steps))
	assert.Equal(t, 1, steps, "the journal holds one payload")
	state, queuedAt := s.runRow(t, run)
	assert.Equal(t, string(domain.RunStateQueued), state, "the result wakes the run")

	var stored []string
	rows, err := s.pool.Query(t.Context(),
		`SELECT payload::text FROM events WHERE project_id = $1 AND event_key = $2 ORDER BY id`, s.project, key)
	require.NoError(t, err)
	for rows.Next() {
		var payload string
		require.NoError(t, rows.Scan(&payload))
		stored = append(stored, payload)
	}
	require.NoError(t, rows.Err())
	rows.Close()
	require.Len(t, stored, 2, "the second event is stored")
	assert.JSONEq(t, `{"carrier":"fedex"}`, stored[1])

	// The timers fire again, as a repeated or late delivery of the second event would: nothing changes.
	_, err = s.pool.Exec(t.Context(), `
		INSERT INTO timers (kind, subject_id, project_id, fire_at) VALUES ('workflow_event', $1, $2, now())
		ON CONFLICT (kind, subject_id) DO UPDATE SET fire_at = now()`, second, s.project)
	require.NoError(t, err)
	s.fire(t)
	assert.Equal(t, row, s.decisionOf(t, run, "shipped"), "the second event does not change the journal")
	again, queuedAgain := s.runRow(t, run)
	assert.Equal(t, state, again)
	assert.Equal(t, queuedAt, queuedAgain, "the second event does not wake the run again")
	require.NoError(t, rec.See())
	shape.conform(t, rec)
}
