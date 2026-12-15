package pipelines

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

func TestPipelinePayloads_ValidJSONForAnyStepRef(t *testing.T) {
	t.Parallel()

	// Go quoting writes these with escapes JSON does not have.
	const stepRef = "a\x00\a\v\x1b\U000e0001z"

	t.Run("PIPE-206 sub-pipeline output keeps a step ref with control characters", func(t *testing.T) {
		t.Parallel()
		raw := aggregateChildStepOutputs([]domain.PipelineStepRun{
			{StepRef: stepRef, Output: json.RawMessage(`{"ok":true}`)},
		})

		var got map[string]map[string]bool
		require.NoError(t, json.Unmarshal(raw, &got))
		assert.Equal(t, map[string]map[string]bool{stepRef: {"ok": true}}, got)
	})
}
