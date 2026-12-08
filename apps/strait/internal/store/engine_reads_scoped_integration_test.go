//go:build integration

package store_test

import (
	"context"
	"testing"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The reads the engine makes about a workflow run answer for the run's own project only: the same ids
// asked through another project's scope find nothing, even though the engine's connection could see
// every project.
func TestEngineReadsAreHeldToTheirProject(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	ownerID := testutil.ID("project-engine-reads-owner")
	otherID := testutil.ID("project-engine-reads-other")
	_, run, stepRun := mustCreateWorkflowStepFixture(t, ctx, q, ownerID, domain.StepCompleted)
	failed := testutil.BuildWorkflowStepRun(run.ID, stepRun.WorkflowStepID, &testutil.WorkflowStepRunOpts{
		Status:  testutil.Ptr(domain.StepFailed),
		StepRef: new("failed-step"),
	})
	require.NoError(t, q.CreateWorkflowStepRun(ctx, failed))

	owner, err := store.NewProjectScope(ownerID)
	require.NoError(t, err)
	other, err := store.NewProjectScope(otherID)
	require.NoError(t, err)

	t.Run("step runs by id", func(t *testing.T) {
		own, err := q.ListWorkflowStepRunsByIDsScoped(ctx, owner, []string{stepRun.ID, failed.ID})
		require.NoError(t, err)
		assert.Len(t, own, 2)
		foreign, err := q.ListWorkflowStepRunsByIDsScoped(ctx, other, []string{stepRun.ID, failed.ID})
		require.NoError(t, err)
		assert.Empty(t, foreign)
	})

	t.Run("one step run by id", func(t *testing.T) {
		got, err := q.GetWorkflowStepRunScoped(ctx, owner, stepRun.ID)
		require.NoError(t, err)
		assert.Equal(t, stepRun.ID, got.ID)
		_, err = q.GetWorkflowStepRunScoped(ctx, other, stepRun.ID)
		require.ErrorIs(t, err, store.ErrWorkflowStepRunNotFound)
	})

	t.Run("statuses and counts", func(t *testing.T) {
		statuses, err := q.ListStepRunStatusesByWorkflowRunScoped(ctx, owner, run.ID)
		require.NoError(t, err)
		assert.Len(t, statuses, 2)
		statuses, err = q.ListStepRunStatusesByWorkflowRunScoped(ctx, other, run.ID)
		require.NoError(t, err)
		assert.Empty(t, statuses)

		open, err := q.CountNonTerminalStepRunsScoped(ctx, owner, run.ID)
		require.NoError(t, err)
		assert.Zero(t, open)

		refs, err := q.ListFailedStepRunRefsScoped(ctx, owner, run.ID)
		require.NoError(t, err)
		assert.Equal(t, []string{"failed-step"}, refs)
		refs, err = q.ListFailedStepRunRefsScoped(ctx, other, run.ID)
		require.NoError(t, err)
		assert.Empty(t, refs)

		summary, err := q.GetWorkflowStepCompletionSummaryScoped(ctx, owner, run.ID)
		require.NoError(t, err)
		assert.Equal(t, []string{"failed-step"}, summary.FailedStepRefs)
		summary, err = q.GetWorkflowStepCompletionSummaryScoped(ctx, other, run.ID)
		require.NoError(t, err)
		assert.Empty(t, summary.FailedStepRefs)
	})

	t.Run("uncounted, running and runnable steps", func(t *testing.T) {
		uncounted, err := q.ListUncountedStepRunsScoped(ctx, owner, run.ID)
		require.NoError(t, err)
		assert.Len(t, uncounted, 2)
		uncounted, err = q.ListUncountedStepRunsScoped(ctx, other, run.ID)
		require.NoError(t, err)
		assert.Empty(t, uncounted)

		for name, list := range map[string]func(store.ProjectScope) ([]domain.WorkflowStepRun, error){
			"running": func(s store.ProjectScope) ([]domain.WorkflowStepRun, error) {
				return q.ListRunningStepRunsByWorkflowRunScoped(ctx, s, run.ID, 10)
			},
			"runnable": func(s store.ProjectScope) ([]domain.WorkflowStepRun, error) {
				return q.ListRunnableStepRunsByWorkflowRunScoped(ctx, s, run.ID, 10)
			},
		} {
			_, err := list(other)
			require.NoError(t, err, name)
		}
	})

	t.Run("outputs", func(t *testing.T) {
		outputs, err := q.GetStepOutputsScoped(ctx, owner, run.ID, []string{stepRun.StepRef})
		require.NoError(t, err)
		assert.Len(t, outputs, 0, "the fixture step has no output yet")

		require.NoError(t, q.UpdateStepRunStatus(ctx, stepRun.ID, domain.StepCompleted, map[string]any{"output": []byte(`{"ok":true}`)}))
		outputs, err = q.GetStepOutputsScoped(ctx, owner, run.ID, []string{stepRun.StepRef})
		require.NoError(t, err)
		assert.Len(t, outputs, 1)
		outputs, err = q.GetStepOutputsScoped(ctx, other, run.ID, []string{stepRun.StepRef})
		require.NoError(t, err)
		assert.Empty(t, outputs)
	})

	t.Run("running runs of a workflow", func(t *testing.T) {
		count, err := q.CountRunningWorkflowRunsScoped(ctx, other, run.WorkflowID)
		require.NoError(t, err)
		assert.Zero(t, count)
	})
}
