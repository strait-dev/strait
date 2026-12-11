//go:build integration

package scheduler_test

import (
	"context"
	"log/slog"
	"testing"
	"time"

	"strait/internal/domain"
	"strait/internal/scheduler"
	"strait/internal/testutil"
	"strait/internal/workflow"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// PIPE-216: the fail_workflow recovery policy ends a stalled run like any other
// end: its open steps and waits are canceled and the pipeline run waiting for it
// hears of the failure.
func TestReaperFailsAStalledPipelineRunWhole(t *testing.T) {
	ctx := context.Background()
	st := intTestStore(t)
	intTestClean(t, ctx)
	pool := getTestDB(t).Pool
	project := testutil.ID("proj-stalled")
	require.NoError(t, st.CreateProject(ctx, &domain.Project{ID: project, OrgID: testutil.ID("org-stalled"), Name: "stalled"}))

	define := func(step domain.WorkflowStep) *domain.Workflow {
		wf := testutil.MustCreateWorkflow(t, ctx, st, &testutil.WorkflowOpts{ProjectID: &project})
		step.WorkflowID = wf.ID
		require.NoError(t, st.CreateWorkflowStep(ctx, &step))
		require.NoError(t, st.CreateWorkflowVersionSnapshot(ctx, wf.ID, wf.Version))
		return wf
	}
	child := define(domain.WorkflowStep{StepRef: "wait", StepType: domain.WorkflowStepTypeWaitForEvent, EventKey: "go"})
	parent := define(domain.WorkflowStep{StepRef: "sub", StepType: domain.WorkflowStepTypeSubWorkflow, SubWorkflowID: child.ID})

	logger := slog.New(slog.DiscardHandler)
	engine := workflow.NewWorkflowEngine(st, intTestQueue(t), logger)
	callback := workflow.NewStepCallback(st, engine, logger)
	parentRun, err := engine.TriggerWorkflow(ctx, parent.ID, project, nil, domain.TriggerManual, nil, nil)
	require.NoError(t, err)
	var childRunID string
	require.NoError(t, pool.QueryRow(ctx,
		`SELECT id FROM workflow_runs WHERE parent_workflow_run_id = $1`, parentRun.ID).Scan(&childRunID))
	_, err = pool.Exec(ctx, `UPDATE workflow_runs SET started_at = now() - interval '1 hour' WHERE id = $1`, childRunID)
	require.NoError(t, err)

	scheduler.NewReaper(st, time.Minute, time.Minute, time.Hour, time.Hour, false, callback).
		WithStalledThreshold(time.Minute).
		WithStalledAction("fail_workflow").
		ReapOnce(ctx)

	failed, err := st.GetWorkflowRun(ctx, childRunID)
	require.NoError(t, err)
	assert.Equal(t, domain.WfStatusFailed, failed.Status)
	assert.Equal(t, "failed by stalled workflow recovery policy", failed.Error)
	var step, wait string
	require.NoError(t, pool.QueryRow(ctx,
		`SELECT status FROM workflow_step_runs WHERE workflow_run_id = $1`, childRunID).Scan(&step))
	assert.Equal(t, string(domain.StepCanceled), step)
	require.NoError(t, pool.QueryRow(ctx,
		`SELECT status FROM event_triggers WHERE workflow_run_id = $1`, childRunID).Scan(&wait))
	assert.Equal(t, domain.EventTriggerStatusCanceled, wait)
	got, err := st.GetWorkflowRun(ctx, parentRun.ID)
	require.NoError(t, err)
	assert.Equal(t, domain.WfStatusFailed, got.Status)
}
