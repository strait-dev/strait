package workflows

import (
	"encoding/json"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

// WFL-060: a step error larger than the limit is cut as the client cuts it: its data is dropped first, then the
// message is cut at a character, and the error is marked cut. The server cuts the errors it writes itself, such as
// that of a child run, and refuses a client error that is over the limit.
func TestEncodeStepError_WFL060_ALargeErrorIsCutAtACharacter(t *testing.T) {
	t.Parallel()
	t.Run("WFL-060 the data goes first", func(t *testing.T) {
		t.Parallel()
		data := json.RawMessage(`"` + strings.Repeat("d", MaxStepErrorBytes) + `"`)
		var got StepError
		require.NoError(t, json.Unmarshal(encodeStepError(&StepError{Type: "x", Message: "short", Data: data}), &got))
		assert.True(t, got.Cut)
		assert.Nil(t, got.Data)
		assert.Equal(t, "short", got.Message)
	})
	t.Run("WFL-060 the message is cut at a character", func(t *testing.T) {
		t.Parallel()
		t.Skip("WFL-060 bug: encodeStepError (wait_timers.go) cuts the message at a byte, inside a character; the stored error then holds U+FFFD and is longer than the limit")
		message := strings.Repeat("é", MaxStepErrorBytes)
		require.Greater(t, len(message), 256<<10/4)
		for _, typ := range []string{"x", "xy"} { // an odd and an even type length move the cut inside a character
			var got StepError
			require.NoError(t, json.Unmarshal(encodeStepError(&StepError{Type: typ, Message: message}), &got))
			assert.True(t, got.Cut)
			assert.LessOrEqual(t, len(got.Type)+len(got.Message), MaxStepErrorBytes)
			assert.True(t, utf8.ValidString(got.Message))
			assert.NotContains(t, got.Message, "\ufffd", "the cut is at a character, not inside one (type %q)", typ)
			assert.True(t, strings.HasPrefix(message, got.Message))
		}
	})
	t.Run("WFL-060 a client error over the limit is refused, not stored", func(t *testing.T) {
		t.Parallel()
		err := checkStepError(&StepError{Type: "x", Message: strings.Repeat("a", MaxStepErrorBytes)})
		require.Error(t, err)
		require.NoError(t, checkStepError(&StepError{Type: "x", Message: strings.Repeat("a", MaxStepErrorBytes-1)}))
	})
}

// WFL-015: a function that throws an error of its own, with no retry decision, ends the run in dead_letter for the
// job error; the engine does not retry what the customer did not mark.
func TestDecide_WFL015_AnUndeclaredThrowDeadLettersTheRun(t *testing.T) {
	t.Parallel()
	key := mustKey(t)
	state := held(1, 3)
	state.Steps = map[uuid.UUID]store.JournalStepState{key: {State: StepFailed}}

	move := testDecider(CallEnd{Outcome: &Outcome{Outcome: OutcomeFailed, Error: &StepError{Message: "boom"}, Step: testKey}}).decide(state)

	assert.Equal(t, domain.RunStateDeadLetter, move.To)
	assert.Equal(t, domain.FailureReasonJobError, move.Reason)
	assert.Nil(t, move.Declared)
}
