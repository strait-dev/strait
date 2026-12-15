//go:build integration

package workflows_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

// The rows of step.select on the joined path: the call saves the select with a wait for each branch, and the
// timers of workflow waits decide it, as the server does. Each run is recorded against specs/workflowselect: a
// call that ends while the select waits is a call that ends without a winner, and the call after the decision
// reads the saved winner.

func TestIntegration_SelectOnTheJoinedPath(t *testing.T) {
	s := newSelectDB(t, "workflows-select")
	twoWay := selectBranches{labelApproved, labelTimeout}

	// opened starts a run, saves its select in a first call that then waits, and returns the recording.
	opened := func(t *testing.T, branches selectBranches, step store.WorkflowWaitStep) (string, *selectCall) {
		t.Helper()
		rec, err := branches.recorder("")
		require.NoError(t, err)
		calls := &selectCall{t: t, rec: rec}
		run := s.run(t)
		calls.call()
		saved := s.open(t, run, 0, step)
		require.Equal(t, store.StepStateWaiting, saved.State)
		calls.suspend()
		return run, calls
	}

	t.Run("WFL-116 the event comes first: its branch and payload are the saved winner, and the timer is closed", func(t *testing.T) {
		key := "approved-" + t.Name()
		run, calls := opened(t, twoWay, selectStep(eventBranch(key), timeoutBranch()))
		s.send(t, key, `{"by":"ana"}`)
		s.fire(t)

		row := s.decision(t, run)
		assert.Equal(t, store.StepStateCompleted, row.State)
		assert.Equal(t, labelApproved, row.DecidedBy)
		assert.JSONEq(t, `{"by":"ana"}`, string(row.Result))
		assert.Equal(t, map[string]string{labelApproved: store.WorkflowWaitResolved, labelTimeout: store.WorkflowWaitCanceled},
			s.waitStates(t, run), "the wait of the timeout closes with the decision")
		// The timer row of the closed wait stays until it is due, and then finds its wait closed.
		_, err := s.pool.Exec(t.Context(), `
			UPDATE timers SET fire_at = now() - interval '1 second' WHERE kind = 'workflow_wait'
			  AND subject_id IN (SELECT id::text FROM workflow_run_waits WHERE run_id = $1)`, run)
		require.NoError(t, err)
		s.fire(t)
		assert.Equal(t, row, s.decision(t, run), "the timeout that fires later changes nothing")
		assert.Equal(t, store.WorkflowWaitCanceled, s.waitStates(t, run)[labelTimeout])
		require.NoError(t, calls.rec.See())
		calls.call()
		calls.chosen(twoWay.of(labelApproved))
		conformSelect(t, calls.rec, len(twoWay))
	})

	t.Run("WFL-117 WFL-126 the timeout fires first: a later event changes nothing and stays stored", func(t *testing.T) {
		key := "late-" + t.Name()
		run, calls := opened(t, twoWay, selectStep(eventBranch(key), timeoutBranch()))
		s.due(t, run)
		s.fire(t)
		row := s.decision(t, run)
		assert.Equal(t, labelTimeout, row.DecidedBy)
		assert.Equal(t, store.StepStateCompleted, row.State)

		s.send(t, key, `{"by":"late"}`)
		s.fire(t)
		after := s.decision(t, run)
		assert.Equal(t, row, after, "the journal does not change")
		assert.Equal(t, map[string]string{labelApproved: store.WorkflowWaitCanceled, labelTimeout: store.WorkflowWaitResolved},
			s.waitStates(t, run))
		var stored, state string
		require.NoError(t, s.pool.QueryRow(t.Context(),
			`SELECT payload::text FROM events WHERE project_id = $1 AND event_key = $2`, s.project, key).Scan(&stored))
		assert.JSONEq(t, `{"by":"late"}`, stored, "the late event is stored")
		require.NoError(t, s.pool.QueryRow(t.Context(), `SELECT state FROM runs WHERE id = $1`, run).Scan(&state))
		assert.Equal(t, string(domain.RunStateRunning), state, "the run does not change")
		require.NoError(t, calls.rec.See())
		calls.call()
		calls.chosen(twoWay.of(labelTimeout))
		conformSelect(t, calls.rec, len(twoWay))
	})

	t.Run("WFL-118 the event and the timeout in the same instant: exactly one winner is saved", func(t *testing.T) {
		key := "tie-" + t.Name()
		run, calls := opened(t, twoWay, selectStep(eventBranch(key), timeoutBranch()))
		s.due(t, run)
		s.send(t, key, `{"by":"tie"}`)
		s.fire(t)

		row := s.decision(t, run)
		require.Contains(t, []string{labelApproved, labelTimeout}, row.DecidedBy)
		states := s.waitStates(t, run)
		resolved := 0
		for _, state := range states {
			if state == store.WorkflowWaitResolved || state == store.WorkflowWaitExpired {
				resolved++
			}
		}
		assert.Equal(t, 1, resolved, "one wait won: %v", states)
		assert.Equal(t, store.WorkflowWaitCanceled, states[otherLabel(twoWay, row.DecidedBy)])
		calls.call()
		calls.chosen(twoWay.of(row.DecidedBy))
		conformSelect(t, calls.rec, len(twoWay))
	})

	t.Run("WFL-122 a child run that completes in a select: its result is the winner payload", func(t *testing.T) {
		branches := selectBranches{labelChild, labelTimeout}
		run, calls := opened(t, branches, selectStep(s.childBranch(), timeoutBranch()))
		s.fire(t)
		s.finishChild(t, run, domain.RunStateCompleted, `{"sent":3}`)
		s.fire(t)

		row := s.decision(t, run)
		assert.Equal(t, labelChild, row.DecidedBy)
		assert.Equal(t, store.StepStateCompleted, row.State)
		assert.JSONEq(t, `{"sent":3}`, string(row.Result))
		assert.Equal(t, store.WorkflowWaitCanceled, s.waitStates(t, run)[labelTimeout])
		calls.call()
		calls.chosen(branches.of(labelChild))
		conformSelect(t, calls.rec, len(branches))
	})

	t.Run("WFL-119 a replay after each possible winner returns the saved one, and a later loser changes nothing", func(t *testing.T) {
		cases := []struct {
			winner string
			decide func(t *testing.T, run, key string)
			state  string
		}{
			{labelApproved, func(t *testing.T, _, key string) { s.send(t, key, `{"ok":true}`) }, store.StepStateCompleted},
			{labelTimeout, func(t *testing.T, run, _ string) { s.due(t, run) }, store.StepStateCompleted},
			{labelChild, func(t *testing.T, run, _ string) {
				s.fire(t)
				s.finishChild(t, run, domain.RunStateCompleted, `{"done":1}`)
			}, store.StepStateCompleted},
			{"canceled", func(t *testing.T, run, _ string) {
				s.fire(t)
				s.finishChild(t, run, domain.RunStateCanceled, "")
			}, store.StepStateFailed},
		}
		branches := selectBranches{labelApproved, labelTimeout, labelChild}
		for _, tc := range cases {
			t.Run(tc.winner, func(t *testing.T) {
				key := "replay-" + t.Name()
				step := selectStep(eventBranch(key), timeoutBranch(), s.childBranch())
				run, calls := opened(t, branches, step)
				tc.decide(t, run, key)
				s.fire(t)
				saved := s.decision(t, run)
				winner := tc.winner
				if winner == "canceled" {
					// A canceled child decides its branch with strait.child_failed.
					winner = labelChild
					assert.Equal(t, store.ErrorTypeChildFailed, errorType(t, saved))
				}
				assert.Equal(t, winner, saved.DecidedBy)
				assert.Equal(t, tc.state, saved.State)

				for i := range 2 {
					calls.call()
					again := s.open(t, run, -1, step)
					assert.False(t, again.Fresh, "replay %d reads the saved row", i)
					assert.Equal(t, winner, again.DecidedBy, "replay %d", i)
					assert.Equal(t, tc.state, again.State, "replay %d", i)
					calls.chosen(branches.of(winner))
				}

				// Every loser that can still fire does: none changes the row.
				s.send(t, key, `{"ok":"late"}`)
				if s.waitStates(t, run)[labelTimeout] == store.WorkflowWaitOpen {
					t.Fatalf("the timeout of a decided select is still open")
				}
				s.fire(t)
				assert.Equal(t, saved, s.decision(t, run), "a loser that fires later does not change the winner")
				require.NoError(t, calls.rec.See())
				conformSelect(t, calls.rec, len(branches))
			})
		}
	})
}
