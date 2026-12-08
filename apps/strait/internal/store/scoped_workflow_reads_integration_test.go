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

// The reads a request makes of a workflow's steps, versions and step runs hold the project of the
// caller. A workflow, version or workflow run of another project lists nothing and finds nothing.
func TestScopedWorkflowReadsHoldTheProject(t *testing.T) {
	ctx := context.Background()
	mustClean(t, ctx)
	q := mustStore(t)

	owner := scopedProject(newID())
	other := scopedProject(newID())
	projectID := owner.ProjectID()

	wf := testutil.MustCreateWorkflow(t, ctx, q, &testutil.WorkflowOpts{ProjectID: &projectID})
	stepJob := testutil.MustCreateJob(t, ctx, q, &testutil.JobOpts{ProjectID: &projectID})
	step := testutil.MustCreateWorkflowStep(t, ctx, q, wf.ID, &testutil.WorkflowStepOpts{JobID: &stepJob.ID})
	require.NoError(t, q.CreateWorkflowVersionSnapshot(ctx, wf.ID, wf.Version))
	versionID := "ver-" + newID()
	_, err := testDB.Pool.Exec(ctx, `UPDATE workflow_versions SET version_id = $2 WHERE workflow_id = $1`, wf.ID, versionID)
	require.NoError(t, err)

	running := domain.WfStatusRunning
	wfRun := testutil.MustCreateWorkflowRun(t, ctx, q, wf.ID, &testutil.WorkflowRunOpts{ProjectID: &projectID, Status: &running})
	stepStatus := domain.StepRunning
	stepRun := testutil.MustCreateWorkflowStepRun(t, ctx, q, wfRun.ID, step.ID, &testutil.WorkflowStepRunOpts{
		Status: &stepStatus, StepRef: &step.StepRef,
	})

	reads := []struct {
		name string
		// count is how many rows the read returns for the scope.
		count func(scope store.ProjectScope) (int, error)
	}{
		{"ListStepsByWorkflowScoped", func(scope store.ProjectScope) (int, error) {
			rows, err := q.ListStepsByWorkflowScoped(ctx, scope, wf.ID)
			return len(rows), err
		}},
		{"ListStepsByWorkflowVersionScoped", func(scope store.ProjectScope) (int, error) {
			rows, err := q.ListStepsByWorkflowVersionScoped(ctx, scope, wf.ID, wf.Version)
			return len(rows), err
		}},
		{"ListWorkflowVersionsScoped", func(scope store.ProjectScope) (int, error) {
			rows, err := q.ListWorkflowVersionsScoped(ctx, scope, wf.ID, 10)
			return len(rows), err
		}},
		{"ListActiveWorkflowVersionsScoped", func(scope store.ProjectScope) (int, error) {
			rows, err := q.ListActiveWorkflowVersionsScoped(ctx, scope, wf.ID)
			return len(rows), err
		}},
		{"ListStepRunsByWorkflowRunScoped", func(scope store.ProjectScope) (int, error) {
			rows, err := q.ListStepRunsByWorkflowRunScoped(ctx, scope, wfRun.ID, 10, nil)
			return len(rows), err
		}},
	}
	for _, read := range reads {
		t.Run("DB-004 the owner lists its rows: "+read.name, func(t *testing.T) {
			n, err := read.count(owner)
			require.NoError(t, err)
			assert.Equal(t, 1, n)
		})
		t.Run("DB-004 another project lists nothing: "+read.name, func(t *testing.T) {
			n, err := read.count(other)
			require.NoError(t, err)
			assert.Zero(t, n)
		})
		t.Run("DB-013 no scope is refused: "+read.name, func(t *testing.T) {
			_, err := read.count(store.ProjectScope{})
			require.ErrorIs(t, err, store.ErrMissingScope)
		})
	}

	t.Run("DB-001 the owner reads a version by its version id", func(t *testing.T) {
		got, err := q.GetWorkflowVersionByVersionIDScoped(ctx, owner, wf.ID, versionID)
		require.NoError(t, err)
		assert.Equal(t, projectID, got.ProjectID)
	})
	t.Run("DB-002 another project gets the answer of an unknown version id", func(t *testing.T) {
		_, foreign := q.GetWorkflowVersionByVersionIDScoped(ctx, other, wf.ID, versionID)
		_, unknown := q.GetWorkflowVersionByVersionIDScoped(ctx, other, wf.ID, "ver-"+newID())
		require.ErrorIs(t, foreign, store.ErrWorkflowVersionNotFound)
		require.ErrorIs(t, unknown, store.ErrWorkflowVersionNotFound)
		assert.Equal(t, unknown.Error(), foreign.Error())
	})
	t.Run("DB-013 no scope is refused for a version by its version id", func(t *testing.T) {
		_, err := q.GetWorkflowVersionByVersionIDScoped(ctx, store.ProjectScope{}, wf.ID, versionID)
		require.ErrorIs(t, err, store.ErrMissingScope)
	})

	t.Run("DB-001 the owner reads a step run by its ref", func(t *testing.T) {
		got, err := q.GetStepRunByWorkflowRunAndRefScoped(ctx, owner, wfRun.ID, step.StepRef)
		require.NoError(t, err)
		assert.Equal(t, stepRun.ID, got.ID)
	})
	t.Run("DB-002 another project does not read a step run by its ref", func(t *testing.T) {
		_, foreign := q.GetStepRunByWorkflowRunAndRefScoped(ctx, other, wfRun.ID, step.StepRef)
		_, unknown := q.GetStepRunByWorkflowRunAndRefScoped(ctx, other, newID(), step.StepRef)
		require.Error(t, foreign)
		require.Error(t, unknown)
		assert.Equal(t, unknown.Error(), foreign.Error())
	})
	t.Run("DB-013 no scope is refused for a step run by its ref", func(t *testing.T) {
		_, err := q.GetStepRunByWorkflowRunAndRefScoped(ctx, store.ProjectScope{}, wfRun.ID, step.StepRef)
		require.ErrorIs(t, err, store.ErrMissingScope)
	})
}
