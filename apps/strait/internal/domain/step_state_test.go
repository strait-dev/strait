package domain

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var glossaryStepStates = []StepState{"running", "waiting", "completed", "failed"}

func TestDOM070_StepStates(t *testing.T) {
	t.Parallel()
	assert.ElementsMatch(t, glossaryStepStates, StepStates())
	for _, want := range glossaryStepStates {
		got, err := ParseStepState(string(want))
		require.NoError(t, err)
		assert.Equal(t, want, got)
	}
	for _, raw := range []string{"pending", "skipped", "canceled", "queued", "", "RUNNING"} {
		_, err := ParseStepState(raw)
		requireUnknownValue(t, err, "step_state")
	}
}

func TestDOM071_StepMoveTable(t *testing.T) {
	t.Parallel()
	allowed := map[[2]StepState]bool{
		{StepStateRunning, StepStateWaiting}:   true,
		{StepStateRunning, StepStateCompleted}: true,
		{StepStateRunning, StepStateFailed}:    true,
		{StepStateWaiting, StepStateRunning}:   true,
		{StepStateWaiting, StepStateCompleted}: true,
		{StepStateWaiting, StepStateFailed}:    true,
	}
	for _, from := range glossaryStepStates {
		assert.Equal(t, from == StepStateCompleted || from == StepStateFailed, from.IsFinal(), "state %s", from)
		for _, to := range glossaryStepStates {
			reason := FailureReasonNone
			if to == StepStateFailed {
				reason = FailureReasonJobError
			}
			got, err := TransitionStep(from, to, reason)
			if allowed[[2]StepState{from, to}] {
				require.NoError(t, err, "%s to %s", from, to)
				assert.Equal(t, to, got)
				continue
			}
			var invalid *InvalidTransitionError
			require.ErrorAs(t, err, &invalid, "%s to %s", from, to)
			assert.Equal(t, "step", invalid.Subject)
		}
	}

	_, err := TransitionStep(StepStateRunning, StepStateFailed, FailureReasonNone)
	requireReasonProblem(t, err, FailureReasonRequired)
	_, err = TransitionStep(StepStateRunning, "skipped", FailureReasonNone)
	requireUnknownValue(t, err, "step_state")
}
