package workflows

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

// The typed error of a failed outcome is stored in declared_error, a jsonb column. The protocol checks the error as
// JSON, and jsonb refuses more, so before this the end of such a call failed on every try and the run was called
// again for ever. Now an error whose typed form cannot be stored declares nothing and goes to the dead letter
// queue, and what is declared is in the form the column takes.
func TestEndFailed_DeclaredErrorIsStorable(t *testing.T) {
	t.Parallel()
	no := false
	ended := func(message string, data string) *StepError {
		e := &StepError{Type: "card_declined", Message: message, Retry: &no}
		if data != "" {
			e.Data = json.RawMessage(data)
		}
		return e
	}

	t.Run("PROTO-035 a storable typed error with retry false ends the run failed", func(t *testing.T) {
		t.Parallel()
		move := endFailed(ended("declined", `{"code":51}`))
		assert.Equal(t, domain.RunStateFailed, move.To)
		require.NotNil(t, move.Declared)
		assert.JSONEq(t, `{"code":51}`, string(move.Declared.Data))
	})

	for _, c := range []struct{ name, message, data string }{
		{"PROTO-035 a NUL in the message declares nothing", "a\x00b", ""},
		{"PROTO-035 the escape of a NUL in the data declares nothing", "declined", `{"k":"a\u0000b"}`},
		{"PROTO-035 a NUL in a key of the data declares nothing", "declined", `{"a\u0000":1}`},
		{"PROTO-035 a number without end in the data declares nothing", "declined", `1e999999`},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			move := endFailed(ended(c.message, c.data))
			assert.Equal(t, domain.RunStateDeadLetter, move.To, "an error that declares nothing goes to a person")
			assert.Nil(t, move.Declared)
		})
	}

	t.Run("PROTO-035 half of a surrogate pair in the data is stored as the replacement character", func(t *testing.T) {
		t.Parallel()
		move := endFailed(ended("declined", `{"half":"\ud800"}`))
		require.NotNil(t, move.Declared)
		assert.Equal(t, domain.RunStateFailed, move.To)
		assert.NotContains(t, string(move.Declared.Data), `\ud800`)
	})

	t.Run("PROTO-035 the failed cleanup of a cleanup run declares only a storable error", func(t *testing.T) {
		t.Parallel()
		move, ok := cleanupFailed(&Outcome{Error: &StepError{Type: ErrTypeCleanupFailed, Message: "x", Data: json.RawMessage(`"\u0000"`)}})
		require.True(t, ok)
		assert.Equal(t, domain.RunStateFailed, move.To)
		assert.Nil(t, move.Declared)
	})
}
