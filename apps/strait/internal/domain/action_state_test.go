package domain

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var glossaryActionStates = []ActionState{
	"proposed", "held", "approved", "rejected", "blocked", "running", "done", "failed",
}

type actionMove struct{ from, to ActionState }

var liveActionMoveSet = map[actionMove]bool{
	{ActionStateProposed, ActionStateHeld}:    true,
	{ActionStateProposed, ActionStateRunning}: true,
	{ActionStateProposed, ActionStateBlocked}: true,
	{ActionStateHeld, ActionStateApproved}:    true,
	{ActionStateHeld, ActionStateRejected}:    true,
	{ActionStateHeld, ActionStateBlocked}:     true,
	{ActionStateApproved, ActionStateRunning}: true,
	{ActionStateApproved, ActionStateBlocked}: true,
	{ActionStateApproved, ActionStateFailed}:  true,
	{ActionStateRunning, ActionStateDone}:     true,
	{ActionStateRunning, ActionStateFailed}:   true,
}

var draftActionMoveSet = map[actionMove]bool{
	{ActionStateProposed, ActionStateHeld}:    true,
	{ActionStateProposed, ActionStateBlocked}: true,
	{ActionStateHeld, ActionStateRejected}:    true,
}

func TestDOM072_ActionStates(t *testing.T) {
	t.Parallel()
	assert.ElementsMatch(t, glossaryActionStates, ActionStates())
	for _, want := range glossaryActionStates {
		got, err := ParseActionState(string(want))
		require.NoError(t, err)
		assert.Equal(t, want, got)
	}
	for _, raw := range []string{"draft", "pending", "completed", "", "HELD"} {
		_, err := ParseActionState(raw)
		requireUnknownValue(t, err, "action_state")
	}
	for _, mode := range []ActionMode{ActionModeLive, ActionModeDraft} {
		got, err := ParseActionMode(string(mode))
		require.NoError(t, err)
		assert.Equal(t, mode, got)
	}
	_, err := ParseActionMode("")
	requireUnknownValue(t, err, "action_mode")
}

func TestDOM073_ActionMoveTable(t *testing.T) {
	t.Parallel()
	tables := map[ActionMode]map[actionMove]bool{
		ActionModeLive:  liveActionMoveSet,
		ActionModeDraft: draftActionMoveSet,
	}
	for mode, allowed := range tables {
		t.Run("DOM-073 all 64 pairs, "+string(mode), func(t *testing.T) {
			t.Parallel()
			accepted := 0
			for _, from := range glossaryActionStates {
				for _, to := range glossaryActionStates {
					got, err := TransitionAction(mode, from, to)
					if allowed[actionMove{from, to}] {
						require.NoError(t, err, "%s to %s", from, to)
						assert.Equal(t, to, got)
						accepted++
						continue
					}
					var invalid *InvalidTransitionError
					require.ErrorAs(t, err, &invalid, "%s to %s", from, to)
					assert.Equal(t, "action", invalid.Subject)
				}
			}
			assert.Equal(t, len(allowed), accepted)
		})
	}

	t.Run("DOM-073 no sequence of draft moves runs an action", func(t *testing.T) {
		t.Parallel()
		reached := map[ActionState]bool{ActionStateProposed: true}
		for range len(glossaryActionStates) {
			for _, from := range glossaryActionStates {
				for _, to := range glossaryActionStates {
					if _, err := TransitionAction(ActionModeDraft, from, to); err == nil && reached[from] {
						reached[to] = true
					}
				}
			}
		}
		assert.False(t, reached[ActionStateApproved])
		assert.False(t, reached[ActionStateRunning])
		assert.False(t, reached[ActionStateDone])
	})

	_, err := TransitionAction("shadow", ActionStateProposed, ActionStateHeld)
	requireUnknownValue(t, err, "action_mode")
	_, err = TransitionAction(ActionModeLive, ActionStateProposed, "draft")
	requireUnknownValue(t, err, "action_state")
}

func TestDOM074_FinalActionStates(t *testing.T) {
	t.Parallel()
	finals := map[ActionState]bool{
		ActionStateDone: true, ActionStateFailed: true, ActionStateRejected: true, ActionStateBlocked: true,
	}
	for _, from := range glossaryActionStates {
		assert.Equal(t, finals[from], from.IsFinal(), "state %s", from)
		if !finals[from] {
			continue
		}
		for _, mode := range []ActionMode{ActionModeLive, ActionModeDraft} {
			for _, to := range glossaryActionStates {
				_, err := TransitionAction(mode, from, to)
				var invalid *InvalidTransitionError
				require.ErrorAs(t, err, &invalid, "%s to %s", from, to)
			}
		}
	}
}

func TestDOM075_HeldActionImpliesWaitingRun(t *testing.T) {
	t.Parallel()
	for _, run := range glossaryRunStates {
		err := CheckActionRunState(ActionModeLive, ActionStateHeld, run)
		if run == RunStateWaiting {
			require.NoError(t, err)
		} else {
			var held *HeldActionRunStateError
			require.ErrorAs(t, err, &held, "run %s", run)
			assert.Equal(t, run, held.RunState)
		}

		// A draft action never holds its run, and no other action state does.
		require.NoError(t, CheckActionRunState(ActionModeDraft, ActionStateHeld, run))
		for _, action := range glossaryActionStates {
			if action != ActionStateHeld {
				require.NoError(t, CheckActionRunState(ActionModeLive, action, run))
			}
		}
	}
	requireUnknownValue(t, CheckActionRunState(ActionModeLive, ActionStateHeld, "executing"), "run_state")
}
