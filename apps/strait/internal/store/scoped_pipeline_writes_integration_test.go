//go:build integration

package store_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
)

// The writes a request makes to pipeline runs, their step runs and the job runs under them, and the
// bulk cancels by filter, hold the project of the caller. A write for another project changes
// nothing and finds nothing, whichever id it names.
func TestConform_ScopedPipelineWritesHoldTheProject(t *testing.T) {
	watchPipelines(t)
	ctx := context.Background()
	mustClean(t, ctx)
	q := mustStore(t)

	owner := scopedProject(newID())
	other := scopedProject(newID())
	now := time.Now().UTC()

	// fixture builds a running pipeline run with one running step run linked to a running job run.
	fixture := func(t *testing.T) (wfRun *domain.PipelineRun, stepRun *domain.PipelineStepRun, jobRun *domain.JobRun) {
		t.Helper()
		projectID := owner.ProjectID()
		wf := testutil.MustCreatePipeline(t, ctx, q, &testutil.PipelineOpts{ProjectID: &projectID})
		stepJob := testutil.MustCreateJob(t, ctx, q, &testutil.JobOpts{ProjectID: &projectID})
		step := testutil.MustCreatePipelineStep(t, ctx, q, wf.ID, &testutil.PipelineStepOpts{JobID: &stepJob.ID})
		running := domain.WfStatusRunning
		wfRun = testutil.MustCreatePipelineRun(t, ctx, q, wf.ID, &testutil.PipelineRunOpts{ProjectID: &projectID, Status: &running})
		jobRun = baseRun(stepJob, newID())
		jobRun.Status = domain.RunStateRunning
		require.NoError(t, q.CreateRun(ctx, jobRun))
		stepStatus := domain.StepRunning
		stepRun = testutil.MustCreatePipelineStepRun(t, ctx, q, wfRun.ID, step.ID, &testutil.PipelineStepRunOpts{
			Status: &stepStatus, StepRef: &step.StepRef, JobRunID: &jobRun.ID,
		})
		return wfRun, stepRun, jobRun
	}
	pipelineRunStatus := func(t *testing.T, id string) domain.PipelineRunStatus {
		t.Helper()
		run, err := q.GetPipelineRun(ctx, id)
		require.NoError(t, err)
		return run.Status
	}
	stepRunStatus := func(t *testing.T, id string) domain.StepRunStatus {
		t.Helper()
		var status domain.StepRunStatus
		require.NoError(t, testDB.Pool.QueryRow(ctx, `SELECT status FROM pipeline_step_runs WHERE id = $1`, id).Scan(&status))
		return status
	}
	jobRunStatus := func(t *testing.T, id string) domain.RunStateName {
		t.Helper()
		run, err := q.GetRun(ctx, id)
		require.NoError(t, err)
		return run.Status
	}

	t.Run("DB-008 a pipeline run status move from another project changes nothing", func(t *testing.T) {
		wfRun, _, _ := fixture(t)
		err := q.UpdatePipelineRunStatusScoped(ctx, other, wfRun.ID, domain.WfStatusRunning, domain.WfStatusPaused, nil)
		require.ErrorIs(t, err, store.ErrPipelineRunNotFound)
		assert.Equal(t, domain.WfStatusRunning, pipelineRunStatus(t, wfRun.ID))

		require.NoError(t, q.UpdatePipelineRunStatusScoped(ctx, owner, wfRun.ID, domain.WfStatusRunning, domain.WfStatusPaused, nil))
		assert.Equal(t, domain.WfStatusPaused, pipelineRunStatus(t, wfRun.ID))
	})

	t.Run("DB-008 a step run status move from another project changes nothing", func(t *testing.T) {
		_, stepRun, _ := fixture(t)
		err := q.UpdateStepRunStatusScoped(ctx, other, stepRun.ID, domain.StepFailed, map[string]any{"error": "stolen"})
		require.ErrorIs(t, err, store.ErrPipelineStepRunNotFound)
		assert.Equal(t, domain.StepRunning, stepRunStatus(t, stepRun.ID))

		require.NoError(t, q.UpdateStepRunStatusScoped(ctx, owner, stepRun.ID, domain.StepCompleted, nil))
		assert.Equal(t, domain.StepCompleted, stepRunStatus(t, stepRun.ID))
	})

	t.Run("DB-008 a step run cancel from another project takes none", func(t *testing.T) {
		wfRun, stepRun, _ := fixture(t)
		canceled, err := q.CancelNonTerminalStepRunsScoped(ctx, other, wfRun.ID, now, "stolen")
		require.NoError(t, err)
		assert.Zero(t, canceled)
		assert.Equal(t, domain.StepRunning, stepRunStatus(t, stepRun.ID))

		canceled, err = q.CancelNonTerminalStepRunsScoped(ctx, owner, wfRun.ID, now, "mine")
		require.NoError(t, err)
		assert.Equal(t, store.CanceledSteps{Steps: 1}, canceled)
		assert.Equal(t, domain.StepCanceled, stepRunStatus(t, stepRun.ID))
	})

	t.Run("DB-008 a job run cancel by pipeline run from another project takes none", func(t *testing.T) {
		wfRun, _, jobRun := fixture(t)
		canceled, err := q.CancelJobRunsByPipelineRunScoped(ctx, other, wfRun.ID, now, "stolen")
		require.NoError(t, err)
		assert.Zero(t, canceled)
		assert.Equal(t, domain.RunStateRunning, jobRunStatus(t, jobRun.ID))

		canceled, err = q.CancelJobRunsByPipelineRunScoped(ctx, owner, wfRun.ID, now, "mine")
		require.NoError(t, err)
		assert.EqualValues(t, 1, canceled)
		assert.Equal(t, domain.RunStateCanceled, jobRunStatus(t, jobRun.ID))
	})

	t.Run("DB-008 a child cancel from another project leaves the children running", func(t *testing.T) {
		job := mustCreateJob(t, ctx, q, owner.ProjectID())
		parent := baseRun(job, newID())
		parent.Status = domain.RunStateRunning
		require.NoError(t, q.CreateRun(ctx, parent))
		child := baseRun(job, newID())
		child.ParentRunID = parent.ID
		require.NoError(t, q.CreateRun(ctx, child))

		canceled, err := q.CancelDescendantsOfRunsScoped(ctx, other, []string{parent.ID}, now, "stolen")
		require.NoError(t, err)
		assert.Zero(t, canceled.Count)
		assert.Equal(t, domain.RunStateQueued, jobRunStatus(t, child.ID))

		canceled, err = q.CancelDescendantsOfRunsScoped(ctx, owner, []string{parent.ID}, now, "mine")
		require.NoError(t, err)
		assert.Equal(t, store.CanceledDescendants{Count: 1, JobIDs: []string{job.ID}}, canceled)
		assert.Equal(t, domain.RunStateCanceled, jobRunStatus(t, child.ID))
	})

	t.Run("DB-008 locking pipeline runs for another project takes none", func(t *testing.T) {
		wfRun, _, _ := fixture(t)
		locked, err := q.LockPipelineRunTreesScoped(ctx, other, []string{wfRun.ID})
		require.NoError(t, err)
		assert.Empty(t, locked)

		locked, err = q.LockPipelineRunTreesScoped(ctx, owner, []string{wfRun.ID})
		require.NoError(t, err)
		require.Len(t, locked, 1)
		assert.Equal(t, wfRun.ID, locked[0].ID)
	})

	t.Run("DB-008 a bulk cancel by filter reaches the runs of the scope only", func(t *testing.T) {
		staging := mustEnvironmentScope(t, ctx, q, owner, "staging")
		production := mustEnvironmentScope(t, ctx, q, owner, "production")
		stagingJob := mustTaggedJob(t, ctx, q, owner.ProjectID(), staging.EnvironmentID())
		stagingRun := mustCreateRun(t, ctx, q, stagingJob)
		productionJob := mustTaggedJob(t, ctx, q, owner.ProjectID(), production.EnvironmentID())
		productionRun := mustCreateRun(t, ctx, q, productionJob)
		filter := store.BulkCancelFilter{TriggeredBy: string(domain.TriggerManual)}

		ids, err := q.BulkCancelByFilterScoped(ctx, other, filter, now, "stolen")
		require.NoError(t, err)
		assert.Empty(t, ids)
		assert.Equal(t, domain.RunStateQueued, jobRunStatus(t, stagingRun.ID))
		assert.Equal(t, domain.RunStateQueued, jobRunStatus(t, productionRun.ID))

		ids, err = q.BulkCancelByFilterScoped(ctx, staging, filter, now, "staging only")
		require.NoError(t, err)
		assert.Equal(t, []string{stagingRun.ID}, ids)
		assert.Equal(t, domain.RunStateQueued, jobRunStatus(t, productionRun.ID))

		ids, err = q.BulkCancelByFilterScoped(ctx, owner, filter, now, "project")
		require.NoError(t, err)
		assert.Equal(t, []string{productionRun.ID}, ids)
	})

	t.Run("DB-013 a write with no scope is refused", func(t *testing.T) {
		wfRun, stepRun, _ := fixture(t)
		err := q.UpdatePipelineRunStatusScoped(ctx, store.ProjectScope{}, wfRun.ID, domain.WfStatusRunning, domain.WfStatusPaused, nil)
		require.ErrorIs(t, err, store.ErrMissingScope)
		err = q.UpdateStepRunStatusScoped(ctx, store.ProjectScope{}, stepRun.ID, domain.StepCompleted, nil)
		require.ErrorIs(t, err, store.ErrMissingScope)
		_, err = q.BulkCancelByFilterScoped(ctx, nil, store.BulkCancelFilter{}, now, "")
		require.ErrorIs(t, err, store.ErrMissingScope)
		assert.Equal(t, domain.WfStatusRunning, pipelineRunStatus(t, wfRun.ID))
	})
}
