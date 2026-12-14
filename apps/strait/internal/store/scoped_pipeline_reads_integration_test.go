//go:build integration

package store_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
)

// The reads a request makes of a pipeline's steps, versions and step runs hold the project of the
// caller. A pipeline, version or pipeline run of another project lists nothing and finds nothing.
func TestScopedPipelineReadsHoldTheProject(t *testing.T) {
	ctx := context.Background()
	mustClean(t, ctx)
	q := mustStore(t)

	owner := scopedProject(newID())
	other := scopedProject(newID())
	projectID := owner.ProjectID()

	wf := testutil.MustCreatePipeline(t, ctx, q, &testutil.PipelineOpts{ProjectID: &projectID})
	stepJob := testutil.MustCreateJob(t, ctx, q, &testutil.JobOpts{ProjectID: &projectID})
	step := testutil.MustCreatePipelineStep(t, ctx, q, wf.ID, &testutil.PipelineStepOpts{JobID: &stepJob.ID})
	require.NoError(t, q.CreatePipelineVersionSnapshot(ctx, wf.ID, wf.Version))
	versionID := "ver-" + newID()
	_, err := testDB.Pool.Exec(ctx, `UPDATE pipeline_versions SET version_id = $2 WHERE pipeline_id = $1`, wf.ID, versionID)
	require.NoError(t, err)

	running := domain.WfStatusRunning
	wfRun := testutil.MustCreatePipelineRun(t, ctx, q, wf.ID, &testutil.PipelineRunOpts{ProjectID: &projectID, Status: &running})
	stepStatus := domain.StepRunning
	stepRun := testutil.MustCreatePipelineStepRun(t, ctx, q, wfRun.ID, step.ID, &testutil.PipelineStepRunOpts{
		Status: &stepStatus, StepRef: &step.StepRef,
	})

	reads := []struct {
		name string
		// count is how many rows the read returns for the scope.
		count func(scope store.ProjectScope) (int, error)
	}{
		{"ListStepsByPipelineScoped", func(scope store.ProjectScope) (int, error) {
			rows, err := q.ListStepsByPipelineScoped(ctx, scope, wf.ID)
			return len(rows), err
		}},
		{"ListStepsByPipelineVersionScoped", func(scope store.ProjectScope) (int, error) {
			rows, err := q.ListStepsByPipelineVersionScoped(ctx, scope, wf.ID, wf.Version)
			return len(rows), err
		}},
		{"ListPipelineVersionsScoped", func(scope store.ProjectScope) (int, error) {
			rows, err := q.ListPipelineVersionsScoped(ctx, scope, wf.ID, 10)
			return len(rows), err
		}},
		{"ListActivePipelineVersionsScoped", func(scope store.ProjectScope) (int, error) {
			rows, err := q.ListActivePipelineVersionsScoped(ctx, scope, wf.ID)
			return len(rows), err
		}},
		{"ListStepRunsByPipelineRunScoped", func(scope store.ProjectScope) (int, error) {
			rows, err := q.ListStepRunsByPipelineRunScoped(ctx, scope, wfRun.ID, 10, nil)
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
		got, err := q.GetPipelineVersionByVersionIDScoped(ctx, owner, wf.ID, versionID)
		require.NoError(t, err)
		assert.Equal(t, projectID, got.ProjectID)
	})
	t.Run("DB-002 another project gets the answer of an unknown version id", func(t *testing.T) {
		_, foreign := q.GetPipelineVersionByVersionIDScoped(ctx, other, wf.ID, versionID)
		_, unknown := q.GetPipelineVersionByVersionIDScoped(ctx, other, wf.ID, "ver-"+newID())
		require.ErrorIs(t, foreign, store.ErrPipelineVersionNotFound)
		require.ErrorIs(t, unknown, store.ErrPipelineVersionNotFound)
		assert.Equal(t, unknown.Error(), foreign.Error())
	})
	t.Run("DB-013 no scope is refused for a version by its version id", func(t *testing.T) {
		_, err := q.GetPipelineVersionByVersionIDScoped(ctx, store.ProjectScope{}, wf.ID, versionID)
		require.ErrorIs(t, err, store.ErrMissingScope)
	})

	t.Run("DB-001 the owner reads a step run by its ref", func(t *testing.T) {
		got, err := q.GetStepRunByPipelineRunAndRefScoped(ctx, owner, wfRun.ID, step.StepRef)
		require.NoError(t, err)
		assert.Equal(t, stepRun.ID, got.ID)
	})
	t.Run("DB-002 another project does not read a step run by its ref", func(t *testing.T) {
		_, foreign := q.GetStepRunByPipelineRunAndRefScoped(ctx, other, wfRun.ID, step.StepRef)
		_, unknown := q.GetStepRunByPipelineRunAndRefScoped(ctx, other, newID(), step.StepRef)
		require.Error(t, foreign)
		require.Error(t, unknown)
		assert.Equal(t, unknown.Error(), foreign.Error())
	})
	t.Run("DB-013 no scope is refused for a step run by its ref", func(t *testing.T) {
		_, err := q.GetStepRunByPipelineRunAndRefScoped(ctx, store.ProjectScope{}, wfRun.ID, step.StepRef)
		require.ErrorIs(t, err, store.ErrMissingScope)
	})
}
