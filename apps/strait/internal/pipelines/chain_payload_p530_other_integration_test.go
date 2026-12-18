//go:build integration

package pipelines_test

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/testutil"
)

// RUNS-236: a chain is a pipeline of two steps. The payload of the second job run is the mapping its step declares,
// filled from the trigger payload and from what the first job run returned, and the first run's output also arrives
// under parent_outputs. The second job starts once, only after the first succeeded.
func TestChainedJobReceivesTheMappedPayload_RUNS236(t *testing.T) {
	ctx := context.Background()
	s := newTimerStack(t)
	wf := testutil.MustCreatePipeline(t, ctx, s.queries, &testutil.PipelineOpts{ProjectID: &s.project})
	second := jobStep("second", "first")
	second.Payload = json.RawMessage(`{"order":"{{order_id}}","invoice":"{{parent_outputs.first.invoice_id}}"}`)
	for _, step := range []domain.PipelineStep{jobStep("first"), second} {
		step.PipelineID, step.JobID = wf.ID, s.jobID
		require.NoError(t, testutil.AddPipelineStep(ctx, s.queries, &step))
	}

	run, err := s.engine.TriggerPipeline(ctx, wf.ID, s.project, json.RawMessage(`{"order_id":"o-7"}`), domain.TriggerManual, nil, nil)
	require.NoError(t, err)
	assert.Equal(t, domain.StepWaiting, s.step(t, run.ID, "second").Status, "the second job waits for the first")

	require.NoError(t, s.endStep(ctx, s.step(t, run.ID, "first"), domain.RunStateCompleted, json.RawMessage(`{"invoice_id":"inv-9"}`)))

	step := s.step(t, run.ID, "second")
	assert.Equal(t, domain.StepRunning, step.Status)
	assert.Equal(t, 1, s.jobRuns(t, step.ID), "the second job run exists once")
	var payload string
	require.NoError(t, s.db.Pool.QueryRow(ctx, `SELECT payload::text FROM runs WHERE id = $1`, step.JobRunID).Scan(&payload))
	var got map[string]json.RawMessage
	require.NoError(t, json.Unmarshal([]byte(payload), &got))
	assert.JSONEq(t, `"o-7"`, string(got["order"]))
	assert.JSONEq(t, `"inv-9"`, string(got["invoice"]))
	assert.JSONEq(t, `{"first":{"invoice_id":"inv-9"}}`, string(got["parent_outputs"]))
}
