package rest

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A draft keeps the request it was saved with, so one that has the old names of a step is read and published as before.
func TestREST581_ADraftWithTheOldNamesIsRead(t *testing.T) {
	t.Parallel()
	req, err := readDraftDefinition([]byte(`{"name":"Order","steps":[
		{"step_ref":"pay","job_id":"charge","compensation_job_id":"refund","compensation_timeout_secs":30,"payload":{"compensation_job_id":"mine"}},
		{"step_ref":"ship","job_id":"ship","undo_job_id":"recall"}]}`))
	require.NoError(t, err)
	require.NotNil(t, req.Steps)
	steps := *req.Steps
	require.Len(t, steps, 2)
	assert.Equal(t, "refund", steps[0].CompensationJobID)
	assert.Equal(t, 30, steps[0].CompensationTimeoutSecs)
	assert.Equal(t, "charge", steps[0].JobID)
	assert.JSONEq(t, `{"compensation_job_id":"mine"}`, string(steps[0].Payload))
	assert.Equal(t, "recall", steps[1].CompensationJobID)
}
