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

// PIPE-282: a trigger payload that names a key twice has one value for it, the last, as JSON in the database has. Every
// step of the run reads that value: the first ones, which start with the trigger, and those that start later; in an
// event key and in a step payload.
func TestConform_PIPE282_AKeyGivenTwiceHasOneValueInEveryStep(t *testing.T) {
	ctx := context.Background()
	s := newTimerStack(t)
	first, later := waitStep("first", "paid-{{id}}"), waitStep("later", "paid-{{id}}", "work")
	work := jobStep("work")
	work.Payload = json.RawMessage(`{"order":"{{id}}"}`)
	wf := testutil.MustCreatePipeline(t, ctx, s.queries, &testutil.PipelineOpts{ProjectID: &s.project})
	for _, step := range []domain.PipelineStep{first, work, later} {
		step.PipelineID = wf.ID
		if step.StepType == domain.PipelineStepTypeJob {
			step.JobID = s.jobID
		}
		require.NoError(t, testutil.AddPipelineStep(ctx, s.queries, &step))
	}
	run, err := s.engine.TriggerPipeline(ctx, wf.ID, s.project, json.RawMessage(`{"id":"a","id":"b"}`), domain.TriggerManual, nil, nil)
	require.NoError(t, err)

	started := s.step(t, run.ID, "work")
	job, err := s.queries.GetRun(ctx, started.JobRunID)
	require.NoError(t, err)
	var payload struct {
		Order string `json:"order"`
	}
	require.NoError(t, json.Unmarshal(job.Payload, &payload))
	require.NoError(t, s.endStep(ctx, started, domain.RunStateCompleted, nil))

	keyOf := func(ref string) (key string) {
		require.NoError(t, s.db.Pool.QueryRow(ctx, `SELECT event_key FROM run_waits WHERE pipeline_step_run_id = $1`,
			s.step(t, run.ID, ref).ID).Scan(&key))
		return key
	}
	assert.Equal(t, "b", payload.Order)
	assert.Equal(t, "paid-b", keyOf("later"))
	assert.Equal(t, "paid-b", keyOf("first"), "the first step waits for another key than the rest of the run")
}
