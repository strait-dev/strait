package pipelines

import (
	"encoding/json"
	"testing"
	"time"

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

	t.Run("PIPE-206 stage notification keeps a step ref with control characters", func(t *testing.T) {
		t.Parallel()
		at := time.Date(2026, 1, 2, 3, 4, 5, 6, time.UTC)
		raw, err := marshalStageNotificationPayload("wf-1", "wfr-1", stepRef, "sr-1", "completed", at)
		require.NoError(t, err)

		var got map[string]string
		require.NoError(t, json.Unmarshal(raw, &got))
		assert.Equal(t, map[string]string{
			"pipeline_id": "wf-1", "pipeline_run_id": "wfr-1", "step_ref": stepRef,
			"step_run_id": "sr-1", "status": "completed", "triggered_at": "2026-01-02T03:04:05Z",
		}, got)
	})
}
