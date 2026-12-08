//go:build integration

package store_test

import (
	"context"
	"testing"
	"time"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The writes a request makes to workflow runs, their step runs and the job runs under them, and the
// bulk cancels by filter, hold the project of the caller. A write for another project changes
// nothing and finds nothing, whichever id it names.
func TestScopedWorkflowWritesHoldTheProject(t *testing.T) {
	ctx := context.Background()
	mustClean(t, ctx)
	q := mustStore(t)

	owner := scopedProject(newID())
	other := scopedProject(newID())
	now := time.Now().UTC()

	// fixture builds a running workflow run with one running step run linked to a running job run.
	fixture := func(t *testing.T) (wfRun *domain.WorkflowRun, stepRun *domain.WorkflowStepRun, jobRun *domain.JobRun) {
		t.Helper()
		projectID := owner.ProjectID()
		wf := testutil.MustCreateWorkflow(t, ctx, q, &testutil.WorkflowOpts{ProjectID: &projectID})
		stepJob := testutil.MustCreateJob(t, ctx, q, &testutil.JobOpts{ProjectID: &projectID})
		step := testutil.MustCreateWorkflowStep(t, ctx, q, wf.ID, &testutil.WorkflowStepOpts{JobID: &stepJob.ID})
		running := domain.WfStatusRunning
		wfRun = testutil.MustCreateWorkflowRun(t, ctx, q, wf.ID, &testutil.WorkflowRunOpts{ProjectID: &projectID, Status: &running})
		jobRun = baseRun(stepJob, newID())
		jobRun.Status = domain.RunStateRunning
		require.NoError(t, q.CreateRun(ctx, jobRun))
		stepStatus := domain.StepRunning
		stepRun = testutil.MustCreateWorkflowStepRun(t, ctx, q, wfRun.ID, step.ID, &testutil.WorkflowStepRunOpts{
			Status: &stepStatus, StepRef: &step.StepRef, JobRunID: &jobRun.ID,
		})
		return wfRun, stepRun, jobRun
	}
	workflowRunStatus := func(t *testing.T, id string) domain.WorkflowRunStatus {
		t.Helper()
		run, err := q.GetWorkflowRun(ctx, id)
		require.NoError(t, err)
		return run.Status
	}
	stepRunStatus := func(t *testing.T, id string) domain.StepRunStatus {
		t.Helper()
		var status domain.StepRunStatus
		require.NoError(t, testDB.Pool.QueryRow(ctx, `SELECT status FROM workflow_step_runs WHERE id = $1`, id).Scan(&status))
		return status
	}
	jobRunStatus := func(t *testing.T, id string) domain.RunStateName {
		t.Helper()
		run, err := q.GetRun(ctx, id)
		require.NoError(t, err)
		return run.Status
	}

	t.Run("DB-008 a workflow run status move from another project changes nothing", func(t *testing.T) {
		wfRun, _, _ := fixture(t)
		err := q.UpdateWorkflowRunStatusScoped(ctx, other, wfRun.ID, domain.WfStatusRunning, domain.WfStatusPaused, nil)
		require.ErrorIs(t, err, store.ErrWorkflowRunNotFound)
		assert.Equal(t, domain.WfStatusRunning, workflowRunStatus(t, wfRun.ID))

		require.NoError(t, q.UpdateWorkflowRunStatusScoped(ctx, owner, wfRun.ID, domain.WfStatusRunning, domain.WfStatusPaused, nil))
		assert.Equal(t, domain.WfStatusPaused, workflowRunStatus(t, wfRun.ID))
	})

	t.Run("DB-008 a step run status move from another project changes nothing", func(t *testing.T) {
		_, stepRun, _ := fixture(t)
		err := q.UpdateStepRunStatusScoped(ctx, other, stepRun.ID, domain.StepFailed, map[string]any{"error": "stolen"})
		require.ErrorIs(t, err, store.ErrWorkflowStepRunNotFound)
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
		assert.EqualValues(t, 1, canceled)
		assert.Equal(t, domain.StepCanceled, stepRunStatus(t, stepRun.ID))
	})

	t.Run("DB-008 a job run cancel by workflow run from another project takes none", func(t *testing.T) {
		wfRun, _, jobRun := fixture(t)
		canceled, err := q.CancelJobRunsByWorkflowRunScoped(ctx, other, wfRun.ID, now, "stolen")
		require.NoError(t, err)
		assert.Zero(t, canceled)
		assert.Equal(t, domain.RunStateRunning, jobRunStatus(t, jobRun.ID))

		canceled, err = q.CancelJobRunsByWorkflowRunScoped(ctx, owner, wfRun.ID, now, "mine")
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

		canceled, err := q.CancelChildRunsByParentIDsScoped(ctx, other, []string{parent.ID}, now, "stolen")
		require.NoError(t, err)
		assert.Zero(t, canceled)
		assert.Equal(t, domain.RunStateQueued, jobRunStatus(t, child.ID))

		canceled, err = q.CancelChildRunsByParentIDsScoped(ctx, owner, []string{parent.ID}, now, "mine")
		require.NoError(t, err)
		assert.EqualValues(t, 1, canceled)
		assert.Equal(t, domain.RunStateCanceled, jobRunStatus(t, child.ID))
	})

	t.Run("DB-008 a bulk workflow run cancel from another project takes none", func(t *testing.T) {
		wfRun, _, _ := fixture(t)
		canceled, err := q.BulkCancelWorkflowRunsScoped(ctx, other, []string{wfRun.ID}, now)
		require.NoError(t, err)
		assert.Empty(t, canceled)
		assert.Equal(t, domain.WfStatusRunning, workflowRunStatus(t, wfRun.ID))

		canceled, err = q.BulkCancelWorkflowRunsScoped(ctx, owner, []string{wfRun.ID}, now)
		require.NoError(t, err)
		assert.Equal(t, []string{wfRun.ID}, canceled)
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
		err := q.UpdateWorkflowRunStatusScoped(ctx, store.ProjectScope{}, wfRun.ID, domain.WfStatusRunning, domain.WfStatusPaused, nil)
		require.ErrorIs(t, err, store.ErrMissingScope)
		err = q.UpdateStepRunStatusScoped(ctx, store.ProjectScope{}, stepRun.ID, domain.StepCompleted, nil)
		require.ErrorIs(t, err, store.ErrMissingScope)
		_, err = q.BulkCancelByFilterScoped(ctx, nil, store.BulkCancelFilter{}, now, "")
		require.ErrorIs(t, err, store.ErrMissingScope)
		assert.Equal(t, domain.WfStatusRunning, workflowRunStatus(t, wfRun.ID))
	})
}
