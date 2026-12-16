package workflows

import (
	"errors"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"

	"strait/internal/domain"
	"strait/internal/store"
)

func TestSaveOutcome_OBS111(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		err  error
		want string
	}{
		{"saved", nil, saveOutcomeSaved},
		{"a refusal is counted by its code", refuse(CodeTooManySteps, "steps", "full"), CodeTooManySteps},
		{"a wrapped refusal", fmt.Errorf("stream: %w", refuse(CodeCodeChanged, "met", "changed")), CodeCodeChanged},
		{"a code the protocol does not have stays bounded", refuse("made_up", "", "no"), saveOutcomeOther},
		{"an error that is no refusal", errors.New("connection reset"), saveOutcomeError},
	} {
		t.Run("OBS-111 "+tc.name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tc.want, saveOutcome(tc.err))
		})
	}
}

func TestEndedCodeChanged_OBS114(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		move store.WorkflowCallMove
		want bool
	}{
		{"the end check", codeChangedMove("the code met 1 of the 2 saved steps and returned"), true},
		{"a call that no longer held the run moves nothing", store.WorkflowCallMove{}, false},
		{"another dead letter", store.WorkflowCallMove{To: domain.RunStateDeadLetter, Reason: domain.FailureReasonNonRetryable}, false},
		{"a run queued again", store.WorkflowCallMove{To: domain.RunStateQueued}, false},
	} {
		t.Run("OBS-114 "+tc.name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tc.want, endedCodeChanged(tc.move))
		})
	}
}
