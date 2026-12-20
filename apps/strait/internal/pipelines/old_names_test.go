package pipelines

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

// What was saved with a name that the API gave up reads as before: a simulation, the input of an undo step, and the
// steps of a pipeline version, which keep their stored names.
func TestREST581_SavedDocumentsWithTheOldNamesAreRead(t *testing.T) {
	t.Parallel()
	saved := `{"status":"failed","execution_plan":[{"step_ref":"pay","would_compensate":true,"compensation_job_id":"refund"}],"undo_order":["pay"]}`
	result, err := ReadSimulation([]byte(saved))
	require.NoError(t, err)
	want := []SimulatedStep{{StepRef: "pay", WouldCompensate: true, CompensationJobID: "refund"}}
	assert.Equal(t, want, result.ExecutionPlan)
	assert.Equal(t, []string{"pay"}, result.UndoOrder)

	written, err := json.Marshal(result)
	require.NoError(t, err)
	assert.NotContains(t, string(written), "compensat")
	again, err := ReadSimulation(written)
	require.NoError(t, err)
	assert.Equal(t, want, again.ExecutionPlan)

	for _, name := range []string{"compensation_job_id", "undo_job_id"} {
		var input undoJobInput
		require.NoError(t, json.Unmarshal([]byte(`{"step_ref":"pay","`+name+`":"refund","original_step_output":{"n":1}}`), &input))
		assert.Equal(t, undoJobInput{StepRef: "pay", CompensationJobID: "refund", OriginalStepOutput: json.RawMessage(`{"n":1}`)}, input)
	}

	var step domain.PipelineStep
	require.NoError(t, json.Unmarshal([]byte(`{"step_ref":"pay","compensation_job_id":"refund","compensation_timeout_secs":30}`), &step))
	assert.Equal(t, "refund", step.CompensationJobID)
	assert.Equal(t, 30, step.CompensationTimeoutSecs)
}
