//go:build integration

package store_test

import (
	"context"
	"encoding/json"
	"log/slog"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/workflows"
)

// WFL-084, WFL-085: one event wakes a block of waiting runs, paired in one read of its key. Each run takes it once,
// with its oldest wait on the key; a run created after the event does not take it; a run that took an event
// before takes the next one, not the same one again. The block is queued in one move.
func TestIntegration_OneEventWakesABlockOfRunsEachTakingItOnce(t *testing.T) {
	ctx := context.Background()
	w := newBenchWorkflow(t, ctx)
	q := store.New(testDB.Pool)
	scope, err := store.NewProjectScope(w.project)
	require.NoError(t, err)
	key := "block.paid." + newID()
	wait := func(name string) store.WorkflowWaitStep {
		return waitStepOf(name, domain.StepTypeWaitForEvent, store.WorkflowWaitSpec{Kind: store.WorkflowWaitEvent, EventKey: key})
	}
	openAndSleep := func(run string, steps ...store.WorkflowWaitStep) {
		t.Helper()
		answer, err := q.OpenWorkflowWaits(ctx, w.opening(run, steps...), benchFits)
		require.NoError(t, err)
		require.Equal(t, store.WorkflowSaved, answer.Verdict)
		for _, step := range answer.Steps {
			require.Equal(t, store.StepStateWaiting, step.State, "no event is stored yet for this run")
		}
		_, err = q.EndWorkflowCall(ctx, scope, store.WorkflowCallEnd{RunID: run, Attempt: 1, Claim: 1},
			func(store.WorkflowCallState) store.WorkflowCallMove {
				return store.WorkflowCallMove{To: domain.RunStateWaiting}
			})
		require.NoError(t, err)
	}
	send := func(payload string) {
		t.Helper()
		event := &domain.KeyEvent{
			EventKey: key, Payload: json.RawMessage(payload), Reach: domain.EventReach{AnyEnvironment: true, Jobs: true},
		}
		require.NoError(t, q.SendKeyEvent(ctx, scopedProject(w.project), event))
	}
	timers := workflows.NewWaitTimers(q, nil, slog.New(slog.DiscardHandler))
	fire := func() {
		t.Helper()
		for {
			taken, err := timers.FireTaken(ctx, func(ctx context.Context, q *store.Queries) ([]store.Timer, error) {
				return q.TakeDueTimers(ctx, timers.TimerKinds(), 500)
			})
			require.NoError(t, err)
			if len(taken) == 0 {
				return
			}
		}
	}
	step := func(run, name string) (state, result string) {
		t.Helper()
		var text *string
		require.NoError(t, testDB.Pool.QueryRow(ctx, `
			SELECT state, result::text FROM workflow_run_steps WHERE run_id = $1 AND name = $2`, run, name).Scan(&state, &text))
		if text != nil {
			result = *text
		}
		return state, result
	}
	runState := func(run string) string {
		t.Helper()
		var state string
		require.NoError(t, testDB.Pool.QueryRow(ctx, `SELECT state FROM runs WHERE id = $1`, run).Scan(&state))
		return state
	}

	runs := w.runningRuns(t, ctx, 3)
	openAndSleep(runs[0], wait("first"), wait("second"))
	openAndSleep(runs[1], wait("first"))
	openAndSleep(runs[2], wait("first"))

	send(`{"n":1}`)
	fire()
	for _, run := range runs {
		state, result := step(run, "first")
		assert.Equal(t, store.StepStateCompleted, state)
		assert.JSONEq(t, `{"n":1}`, result)
		assert.Equal(t, string(domain.RunStateQueued), runState(run), "a waiting run with a result is queued")
	}
	state, _ := step(runs[0], "second")
	assert.Equal(t, store.StepStateWaiting, state, "a run takes an event once: its second wait on the key stays open")

	late := w.runningRuns(t, ctx, 1)[0]
	openAndSleep(late, wait("first"))
	send(`{"n":2}`)
	fire()
	state, result := step(runs[0], "second")
	assert.Equal(t, store.StepStateCompleted, state)
	assert.JSONEq(t, `{"n":2}`, result, "the run used the first event, so it takes the next one")
	state, result = step(late, "first")
	assert.Equal(t, store.StepStateCompleted, state)
	assert.JSONEq(t, `{"n":2}`, result, "an event stored before the run was created is not taken")
	assert.Equal(t, string(domain.RunStateQueued), runState(late))
}
