//go:build integration

package workflows_test

import (
	"context"
	"log/slog"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/pipelines"
	"strait/internal/store"
	"strait/internal/testutil/tracelog/wftrace"
	"strait/internal/workflows"
)

// wakeSlack is what a wake may take past the poll interval of the timer driver: the transaction that resolves
// the wait, on a loaded test machine.
const wakeSlack = time.Second

// WFL-068: a one minute sleep wakes within the poll interval of the timer driver plus a small slack, and never
// before its due time. The driver leads as the server runs it (pipelines.TimerDriver.Run with the wait timers of
// workflows as an owner) and sleeps until the next timer is due, at most TimerIdleInterval; a timer written due
// within two intervals notifies it on LISTEN/NOTIFY (timers_wake), so it looks again at once. The sleep is opened
// for one minute and its due time then moved to 1.5 s from now, as the clock reaching its last seconds; the move
// writes the timer and notifies the leader. Recorded against specs/workflowwait: one sleep that fires once.
func TestConform_WFL068_ASleepWakesWithinThePollIntervalOfTheTimerDriver(t *testing.T) {
	s := newSelectDB(t, "workflows-sleep-wake")
	shape := waitShape{kind: []string{"sleep"}, dur: []string{"1"}, after: []string{"{}"}}
	rec := wftrace.New(wftrace.Vars{}, shape.start()...)

	run := s.run(t)
	require.NoError(t, rec.Record("Create", nil, wftrace.Set("created", true)))
	require.NoError(t, rec.Record("Claim", nil, wftrace.Run("running")))
	saved := s.open(t, run, 0, store.WorkflowWaitStep{
		Key: domain.StepKey("", "pause", 0), Name: "pause", Type: string(domain.StepTypeSleep),
		Waits: []store.WorkflowWaitSpec{{Kind: store.WorkflowWaitSleep, Sleep: time.Minute}},
	})
	require.Equal(t, store.StepStateWaiting, saved.State)
	require.NoError(t, rec.Record("OpenCommit", nil, wftrace.Wait("1", "open")))
	s.waitOn(t, run)
	require.NoError(t, rec.Record("Suspend", nil, wftrace.Run("waiting")))

	var opened, due time.Time
	require.NoError(t, s.pool.QueryRow(t.Context(),
		`SELECT opened_at, due_at FROM workflow_run_waits WHERE run_id = $1`, run).Scan(&opened, &due))
	assert.WithinDuration(t, opened.Add(time.Minute), due, time.Second, "the sleep is due one minute after it opened")

	logger := slog.New(slog.DiscardHandler)
	driver := pipelines.NewTimerDriver(s.q, pipelines.NewStepCallback(s.q, nil, logger), s.url, logger,
		workflows.NewWaitTimers(s.q, nil, logger))
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		defer close(done)
		driver.Run(ctx)
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})

	require.NoError(t, s.pool.QueryRow(t.Context(), `
		WITH w AS (
			UPDATE workflow_run_waits SET due_at = clock_timestamp() + interval '1500 milliseconds'
			WHERE run_id = $1 AND state = 'open'
			RETURNING id, due_at
		), timer AS (
			UPDATE timers SET fire_at = w.due_at FROM w
			WHERE kind = 'workflow_wait' AND subject_id = w.id::text
			RETURNING timers.fire_at
		)
		SELECT fire_at FROM timer`, run).Scan(&due))

	require.Eventually(t, func() bool {
		state, _ := s.runRow(t, run)
		return state == string(domain.RunStateQueued)
	}, 10*time.Second, 10*time.Millisecond, "the sleep wakes the run")
	require.NoError(t, rec.Record("Fire", []any{1}, wftrace.Wait("1", "timeout"), wftrace.Run("queued")))

	var closed time.Time
	var state string
	require.NoError(t, s.pool.QueryRow(t.Context(),
		`SELECT state, closed_at FROM workflow_run_waits WHERE run_id = $1`, run).Scan(&state, &closed))
	assert.Equal(t, store.WorkflowWaitResolved, state, "the sleep ended")
	wake := closed.Sub(due)
	assert.GreaterOrEqual(t, wake, time.Duration(0), "the sleep never wakes before its due time")
	assert.LessOrEqual(t, wake, store.TimerIdleInterval+wakeSlack, "the sleep wakes within the poll interval plus slack")
	row := s.decisionOf(t, run, "pause")
	assert.Equal(t, store.StepStateCompleted, row.State, "the journal row of the sleep is completed")
	require.NoError(t, rec.See())
	shape.conform(t, rec)
}
