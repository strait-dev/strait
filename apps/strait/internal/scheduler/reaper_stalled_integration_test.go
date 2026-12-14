//go:build integration

package scheduler_test

import (
	"context"
	"log/slog"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/pipelines"
	"strait/internal/scheduler"
	"strait/internal/testutil"
)

// The fail_pipeline recovery policy ends a stalled run like any other end: its
// open steps and waits are canceled and the pipeline run waiting for it hears of
// the failure.
func TestReaperFailsAStalledPipelineRunWhole_PIPE216(t *testing.T) {
	ctx := context.Background()
	st := intTestStore(t)
	intTestClean(t, ctx)
	pool := getTestDB(t).Pool
	project := testutil.ID("proj-stalled")
	require.NoError(t, st.CreateProject(ctx, &domain.Project{ID: project, OrgID: testutil.ID("org-stalled"), Name: "stalled"}))

	define := func(step domain.PipelineStep) *domain.Pipeline {
		wf := testutil.MustCreatePipeline(t, ctx, st, &testutil.PipelineOpts{ProjectID: &project})
		step.PipelineID = wf.ID
		require.NoError(t, st.CreatePipelineStep(ctx, &step))
		require.NoError(t, st.CreatePipelineVersionSnapshot(ctx, wf.ID, wf.Version))
		return wf
	}
	child := define(domain.PipelineStep{StepRef: "wait", StepType: domain.PipelineStepTypeWaitForEvent, EventKey: "go"})
	parent := define(domain.PipelineStep{StepRef: "sub", StepType: domain.PipelineStepTypeSubPipeline, SubPipelineID: child.ID})

	logger := slog.New(slog.DiscardHandler)
	engine := pipelines.NewPipelineEngine(st, intTestQueue(t), logger)
	callback := pipelines.NewStepCallback(st, engine, logger)
	parentRun, err := engine.TriggerPipeline(ctx, parent.ID, project, nil, domain.TriggerManual, nil, nil)
	require.NoError(t, err)
	var childRunID string
	require.NoError(t, pool.QueryRow(ctx,
		`SELECT id FROM pipeline_runs WHERE parent_pipeline_run_id = $1`, parentRun.ID).Scan(&childRunID))
	_, err = pool.Exec(ctx, `UPDATE pipeline_runs SET started_at = now() - interval '1 hour' WHERE id = $1`, childRunID)
	require.NoError(t, err)

	scheduler.NewReaper(st, time.Minute, time.Minute, time.Hour, time.Hour, false, callback).
		WithStalledThreshold(time.Minute).
		WithStalledAction("fail_pipeline").
		ReapOnce(ctx)

	failed, err := st.GetPipelineRun(ctx, childRunID)
	require.NoError(t, err)
	assert.Equal(t, domain.WfStatusFailed, failed.Status)
	assert.Equal(t, "failed by stalled pipeline recovery policy", failed.Error)
	var step, wait string
	require.NoError(t, pool.QueryRow(ctx,
		`SELECT status FROM pipeline_step_runs WHERE pipeline_run_id = $1`, childRunID).Scan(&step))
	assert.Equal(t, string(domain.StepCanceled), step)
	require.NoError(t, pool.QueryRow(ctx,
		`SELECT status FROM event_triggers WHERE pipeline_run_id = $1`, childRunID).Scan(&wait))
	assert.Equal(t, domain.EventTriggerStatusCanceled, wait)
	got, err := st.GetPipelineRun(ctx, parentRun.ID)
	require.NoError(t, err)
	assert.Equal(t, domain.WfStatusFailed, got.Status)
}
