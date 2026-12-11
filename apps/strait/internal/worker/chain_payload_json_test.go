package worker

import (
	"encoding/json"
	"testing"

	"strait/internal/domain"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// goOnlyEscapes holds runes that Go quoting writes with escapes JSON does not have.
const goOnlyEscapes = "a\x00\a\v\x1b[31m\U000e0001z"

func TestChainPayloads_ValidJSONForAnyText(t *testing.T) {
	t.Parallel()

	t.Run("RUNS-308 on-failure payload keeps an error with control characters", func(t *testing.T) {
		t.Parallel()
		raw, err := marshalOnFailurePayload(
			&domain.Job{ID: "job-1"},
			&domain.JobRun{ID: "run-1", Status: domain.RunStateDeadLetter, Attempt: 2, Payload: json.RawMessage(`{"in":1}`)},
			goOnlyEscapes,
		)
		require.NoError(t, err)

		var got onFailurePayload
		require.NoError(t, json.Unmarshal(raw, &got))
		assert.Equal(t, goOnlyEscapes, got.Error)
		assert.JSONEq(t, `{"in":1}`, string(got.OriginalInput))
	})

	t.Run("RUNS-308 payload mapping keeps a field name with control characters", func(t *testing.T) {
		t.Parallel()
		mapping, err := json.Marshal(map[string]string{goOnlyEscapes: "a"})
		require.NoError(t, err)

		raw, err := applyPayloadMapping(json.RawMessage(`{"a":1}`), mapping)
		require.NoError(t, err)

		var got map[string]int
		require.NoError(t, json.Unmarshal(raw, &got))
		assert.Equal(t, map[string]int{goOnlyEscapes: 1}, got)
	})
}
