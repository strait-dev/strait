//go:build integration

package workflows_test

import (
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/store"
)

// otherBranch is a second event branch of a select.
func otherBranch(key string) store.WorkflowWaitSpec {
	branch := eventBranch(key)
	branch.Label = "other"
	return branch
}

// waitState is the state of the wait of a step with one wait.
func (s *selectDB) waitState(t *testing.T, run string, step uuid.UUID) (state string) {
	t.Helper()
	require.NoError(t, s.pool.QueryRow(t.Context(),
		`SELECT state FROM workflow_run_waits WHERE run_id = $1 AND step_key = $2`, run, step).Scan(&state))
	return state
}

// WFL-265: only the first result of a select counts. A branch that loses in the batch that decides the select takes
// no event, so the event is there for another wait of the run, which no later timer would bring it to.
func TestWFL265_ALosingBranchOfASelectLeavesItsEventToTheOtherWaitsOfTheRun(t *testing.T) {
	selectAndWait := func(t *testing.T, s *selectDB, second store.WorkflowWaitSpec) (run string, alone store.WorkflowWaitStep) {
		t.Helper()
		run = s.run(t)
		require.Equal(t, store.StepStateWaiting, s.open(t, run, 0, selectStep(eventBranch("a"), second)).State)
		alone = eventStep("alone", "b", 0, nil)
		require.Equal(t, store.StepStateWaiting, s.open(t, run, -1, alone).State)
		return run, alone
	}

	for name, apart := range map[string]bool{"one batch": false, "two batches": true} {
		t.Run(name, func(t *testing.T) {
			s := newSelectDB(t, "workflows-wait-batch-loser")
			run, alone := selectAndWait(t, s, otherBranch("b"))
			s.send(t, "a", `{"from":"a"}`)
			if apart {
				s.fire(t)
			}
			s.send(t, "b", `{"from":"b"}`)
			s.fire(t)

			require.Equal(t, labelApproved, s.decision(t, run).DecidedBy)
			assert.Equal(t, map[string]string{
				labelApproved: store.WorkflowWaitResolved, "other": store.WorkflowWaitCanceled, "": store.WorkflowWaitResolved,
			}, s.waitStates(t, run))
			assert.JSONEq(t, `{"from":"b"}`, string(s.decisionOf(t, run, "alone").Result))
			assert.Equal(t, store.WorkflowWaitResolved, s.waitState(t, run, alone.Key))
		})
	}

	// The losing branch is there for its timeout, which looks for a stored event first.
	t.Run("the timeout of the losing branch is due in the batch", func(t *testing.T) {
		s := newSelectDB(t, "workflows-wait-batch-loser")
		second := otherBranch("b")
		second.Label, second.Timeout = labelTimeout, 48*time.Hour
		run, alone := selectAndWait(t, s, second)
		s.due(t, run)
		s.send(t, "a", `{"from":"a"}`)
		s.send(t, "b", `{"from":"b"}`)
		s.fire(t)

		require.Equal(t, labelApproved, s.decision(t, run).DecidedBy)
		assert.Equal(t, store.WorkflowWaitResolved, s.waitState(t, run, alone.Key))
	})
}

// WFL-266: one batch pairs an event with the waits of many runs, and reads the events of a key from the creation of
// the oldest run. A younger run still takes only the events stored after its own creation.
func TestWFL266_AnEventWakesTheRunCreatedBeforeItAndNotTheOneCreatedAfter(t *testing.T) {
	s := newSelectDB(t, "workflows-wait-batch-runs")
	step := eventStep("shipped", "order.shipped", 0, nil)
	before := s.run(t)
	require.Equal(t, store.StepStateWaiting, s.open(t, before, 0, step).State)
	s.send(t, "order.shipped", `{"n":1}`)
	after := s.run(t)
	require.Equal(t, store.StepStateWaiting, s.open(t, after, 0, step).State)

	s.fire(t)
	assert.Equal(t, store.WorkflowWaitResolved, s.waitState(t, before, step.Key))
	assert.Equal(t, store.WorkflowWaitOpen, s.waitState(t, after, step.Key), "the event is older than the run")

	s.send(t, "order.shipped", `{"n":2}`)
	s.fire(t)
	assert.JSONEq(t, `{"n":1}`, string(s.decisionOf(t, before, "shipped").Result))
	assert.JSONEq(t, `{"n":2}`, string(s.decisionOf(t, after, "shipped").Result))
}

// WFL-268: the timer of an event that was stored before the run was created fires after the run opened its wait. The
// wait does not take the event, and the next one ends it.
func TestWFL268_ALateTimerOfAnEventOlderThanTheRunDoesNotWakeIt(t *testing.T) {
	s := newSelectDB(t, "workflows-wait-batch-late")
	step := eventStep("shipped", "order.shipped", 0, nil)
	old := s.sendEvent(t, "order.shipped", `{"n":1}`)
	run := s.run(t)
	require.Equal(t, store.StepStateWaiting, s.open(t, run, 0, step).State)
	var timers int
	require.NoError(t, s.pool.QueryRow(t.Context(), `SELECT count(*) FROM timers WHERE subject_id = $1 AND kind = $2`, old, string(store.TimerWorkflowEvent)).Scan(&timers))
	require.Equal(t, 1, timers, "the event still asks for a delivery")

	s.fire(t)
	assert.Equal(t, store.WorkflowWaitOpen, s.waitState(t, run, step.Key))
	s.sendEvent(t, "order.shipped", `{"n":2}`)
	s.fire(t)
	assert.JSONEq(t, `{"n":2}`, string(s.decisionOf(t, run, "shipped").Result))
}

// WFL-118: two branches of a select are ready in one batch. One wins and the other is closed: of two events the
// branch that comes first in the code, also when its event came last, and an event before a sleep that is due, whichever
// comes first in the code.
func TestWFL118_TwoBranchesReadyInOneBatchHaveOneWinner(t *testing.T) {
	for _, tc := range []struct {
		name     string
		branches []store.WorkflowWaitSpec
		events   []string
		winner   string
	}{
		{"two events in code order", []store.WorkflowWaitSpec{eventBranch("a"), otherBranch("b")}, []string{"a", "b"}, labelApproved},
		{"two events against code order", []store.WorkflowWaitSpec{eventBranch("a"), otherBranch("b")}, []string{"b", "a"}, labelApproved},
		{"an event, then a sleep", []store.WorkflowWaitSpec{eventBranch("a"), timeoutBranch()}, []string{"a"}, labelApproved},
		{"a sleep, then an event", []store.WorkflowWaitSpec{timeoutBranch(), eventBranch("a")}, []string{"a"}, labelApproved},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := newSelectDB(t, "workflows-wait-batch-winner")
			run := s.run(t)
			require.Equal(t, store.StepStateWaiting, s.open(t, run, 0, selectStep(tc.branches...)).State)
			s.waitOn(t, run)
			for _, key := range tc.events {
				s.send(t, key, `{"from":"`+key+`"}`)
			}
			loser := tc.branches[0].Label
			if loser == tc.winner {
				loser = tc.branches[1].Label
			}
			if loser == labelTimeout {
				s.due(t, run)
			}
			s.fire(t)

			row := s.decision(t, run)
			assert.Equal(t, tc.winner, row.DecidedBy)
			assert.JSONEq(t, `{"from":"a"}`, string(row.Result))
			assert.Equal(t, map[string]string{tc.winner: store.WorkflowWaitResolved, loser: store.WorkflowWaitCanceled}, s.waitStates(t, run))
		})
	}
}

// WFL-081: a wait that opens after several events of its key were stored takes the oldest of them.
func TestWFL081_AWaitThatOpensAfterTwoEventsTakesTheOldest(t *testing.T) {
	s := newSelectDB(t, "workflows-wait-stored-events")
	run := s.run(t)
	first := s.sendEvent(t, "order.shipped", `{"n":1}`)
	s.sendEvent(t, "order.shipped", `{"n":2}`)

	saved := s.open(t, run, 0, eventStep("shipped", "order.shipped", 0, nil))
	assert.Equal(t, store.StepStateCompleted, saved.State)
	assert.JSONEq(t, `{"n":1}`, string(s.decisionOf(t, run, "shipped").Result))
	var matched string
	require.NoError(t, s.pool.QueryRow(t.Context(),
		`SELECT matched_event_id::text FROM workflow_run_waits WHERE run_id = $1`, run).Scan(&matched))
	assert.Equal(t, first, matched)
}
