//go:build integration

package pipelines_test

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/pipelines"
)

// PIPE-176: the debug view of a run the engine moved is built from its step runs and the
// decisions the engine wrote, and tells why a step was skipped.
func TestConform_DebugViewIsBuiltFromStoredStepsAndDecisions_PIPE176(t *testing.T) {
	ctx := t.Context()
	s := newTimerStack(t)
	never := jobStep("never", "first")
	never.Condition = json.RawMessage(`{"type":"step_status","step_ref":"first","status":"failed"}`)
	run := s.run(t, jobStep("first"), never, jobStep("last", "first"))
	s.finish(t, run.ID, "first", domain.RunStateCompleted, `{}`)

	run, err := s.queries.GetPipelineRun(ctx, run.ID)
	require.NoError(t, err)
	steps, err := s.queries.ListStepsByPipelineVersionScoped(ctx, projectScope(t, s.project), run.PipelineID, run.PipelineVersion)
	require.NoError(t, err)
	stepRuns, err := s.queries.ListStepRunsByPipelineRun(ctx, run.ID, 100, nil)
	require.NoError(t, err)
	decisions, err := s.queries.ListPipelineStepDecisions(ctx, projectScope(t, s.project), run.ID, "", "", 100, nil)
	require.NoError(t, err)
	view, err := pipelines.BuildDebugView(run, steps, stepRuns, decisions, nil)
	require.NoError(t, err)

	byRef := make(map[string]pipelines.DebugStep)
	for _, step := range view.Steps {
		byRef[step.StepRef] = step
	}
	require.Len(t, byRef, 3)
	assert.EqualValues(t, domain.StepCompleted, byRef["first"].Status)
	assert.EqualValues(t, domain.StepSkipped, byRef["never"].Status)
	assert.EqualValues(t, domain.StepRunning, byRef["last"].Status)
	require.NotEmpty(t, byRef["never"].Decisions, "the view says why the step was skipped")
	for _, decision := range byRef["never"].Decisions {
		assert.NotEmpty(t, decision.Type)
		assert.NotEmpty(t, decision.Decision)
	}
}

// PIPE-189: the end of a run is told from the past runs of the same pipeline, and moves
// with the steps that are left.
func TestConform_ExpectedCompletionFromPastRuns_PIPE189(t *testing.T) {
	ctx := t.Context()
	s := newTimerStack(t)
	scope := projectScope(t, s.project)
	past := s.run(t, jobStep("a"), jobStep("b", "a"), jobStep("c", "b"))
	for _, ref := range []string{"a", "b", "c"} {
		s.finish(t, past.ID, ref, domain.RunStateCompleted, `{}`)
	}
	_, err := s.db.Pool.Exec(ctx, `
		UPDATE pipeline_step_runs SET finished_at = started_at + CASE step_ref WHEN 'a' THEN 60 WHEN 'b' THEN 120 ELSE 30 END * interval '1 second'
		WHERE pipeline_run_id = $1`, past.ID)
	require.NoError(t, err)

	typical, err := s.queries.ListTypicalStepTimes(ctx, scope, past.PipelineID)
	require.NoError(t, err)
	assert.Equal(t, map[string]time.Duration{"a": time.Minute, "b": 2 * time.Minute, "c": 30 * time.Second}, typical)

	run, err := s.engine.TriggerPipeline(ctx, past.PipelineID, s.project, nil, domain.TriggerManual, nil, nil)
	require.NoError(t, err)
	left := func() time.Duration {
		run, err := s.queries.GetPipelineRun(ctx, run.ID)
		require.NoError(t, err)
		steps, err := s.queries.ListStepsByPipelineVersionScoped(ctx, scope, run.PipelineID, run.PipelineVersion)
		require.NoError(t, err)
		progress, err := s.queries.ListStepProgressScoped(ctx, scope, run.ID)
		require.NoError(t, err)
		now := time.Now()
		expected := pipelines.ExpectedCompletion(run, steps, progress, typical, now)
		require.NotNil(t, expected)
		return expected.Sub(now)
	}
	assert.InDelta(t, 210, left().Seconds(), 10)
	s.finish(t, run.ID, "a", domain.RunStateCompleted, `{}`)
	assert.InDelta(t, 150, left().Seconds(), 10, "only the steps that are left count")

	foreign := projectScope(t, "00000000-0000-7000-8000-0000000000ff")
	progress, err := s.queries.ListStepProgressScoped(ctx, foreign, run.ID)
	require.NoError(t, err)
	assert.Empty(t, progress)
	typical, err = s.queries.ListTypicalStepTimes(ctx, foreign, run.PipelineID)
	require.NoError(t, err)
	assert.Empty(t, typical)
}
