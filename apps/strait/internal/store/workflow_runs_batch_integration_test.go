//go:build integration

package store_test

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
)

func TestRetryWorkflowRunBootstrapBatchAndCopyRunStates(t *testing.T) {
	ctx := context.Background()
	mustClean(t, ctx)
	q := mustStore(t)
	projectID := newID()
	workflow := testutil.MustCreateWorkflow(t, ctx, q, &testutil.WorkflowOpts{ProjectID: &projectID})
	job := testutil.MustCreateJob(t, ctx, q, &testutil.JobOpts{ProjectID: &projectID})
	refA, refB := "a", "b"
	stepA := testutil.MustCreateWorkflowStep(t, ctx, q, workflow.ID,
		&testutil.WorkflowStepOpts{JobID: &job.ID, StepRef: &refA})
	stepB := testutil.MustCreateWorkflowStep(t, ctx, q, workflow.ID,
		&testutil.WorkflowStepOpts{JobID: &job.ID, StepRef: &refB})
	require.NoError(t, q.CreateWorkflowVersionSnapshot(ctx, workflow.ID, workflow.Version))

	scope, err := store.NewProjectScope(projectID)
	require.NoError(t, err)
	now := time.Now().UTC()
	finished := now
	retryID := domain.NewIDString()
	retry := &domain.WorkflowRun{
		ID: retryID, WorkflowID: workflow.ID, ProjectID: projectID,
		WorkflowVersion: workflow.Version,
	}
	stepRuns := []domain.WorkflowStepRun{
		{
			ID: domain.NewIDString(), WorkflowRunID: retryID, WorkflowStepID: stepA.ID,
			StepRef: refA, Status: domain.StepCompleted, Output: json.RawMessage(`{"ok":true}`),
			DepsRequired: 0, Attempt: 2, StartedAt: &now, FinishedAt: &finished, Counted: true,
		},
		{
			ID: domain.NewIDString(), WorkflowRunID: retryID, WorkflowStepID: stepB.ID,
			StepRef: refB, Status: domain.StepPending, DepsRequired: 1, DepsCompleted: 1,
		},
	}

	require.NoError(t, q.CreateRetryWorkflowRunBootstrap(ctx, scope, retry, stepRuns, now, 0))

	stored, err := q.GetWorkflowRunScoped(ctx, scope, retryID)
	require.NoError(t, err)
	assert.Equal(t, domain.WfStatusRunning, stored.Status)
	require.NotNil(t, stored.StartedAt)
	assert.WithinDuration(t, now, *stored.StartedAt, time.Second)
	gotStepRuns, err := q.ListStepRunsByWorkflowRunScoped(ctx, scope, retryID, 100, nil)
	require.NoError(t, err)
	require.Len(t, gotStepRuns, 2)
	byRef := map[string]domain.WorkflowStepRun{}
	for _, sr := range gotStepRuns {
		byRef[sr.StepRef] = sr
	}
	assert.Equal(t, domain.StepCompleted, byRef[refA].Status)
	assert.JSONEq(t, `{"ok":true}`, string(byRef[refA].Output))
	assert.Equal(t, 2, byRef[refA].Attempt)
	assert.Equal(t, domain.StepPending, byRef[refB].Status)
	assert.Equal(t, 1, byRef[refB].DepsCompleted)
	assert.Equal(t, 1, byRef[refB].DepsRequired)
	assert.Equal(t, 1, byRef[refB].Attempt)

	queued := domain.RunStateQueued
	sourceRun := testutil.MustCreateRun(t, ctx, q, job, &testutil.RunOpts{Status: &queued})
	require.NoError(t, q.UpsertRunState(ctx, &domain.RunState{
		RunID: sourceRun.ID, StateKey: "cursor", Value: json.RawMessage(`7`),
	}))
	require.NoError(t, q.UpsertRunState(ctx, &domain.RunState{
		RunID: sourceRun.ID, StateKey: "fresh", Value: json.RawMessage(`true`),
	}))
	require.NoError(t, q.UpsertRunState(ctx, &domain.RunState{
		RunID: retryID, StateKey: "cursor", Value: json.RawMessage(`99`),
	}))
	require.NoError(t, q.CopyRunStates(ctx, scope, []store.RunStateCopy{
		{FromRunID: sourceRun.ID, ToRunID: retryID},
	}))
	kept, err := q.GetRunState(ctx, retryID, "cursor")
	require.NoError(t, err)
	assert.JSONEq(t, `99`, string(kept.Value))
	copied, err := q.GetRunState(ctx, retryID, "fresh")
	require.NoError(t, err)
	assert.JSONEq(t, `true`, string(copied.Value))

	t.Run("DB-012 a refused batched step insert rolls the retry run back", func(t *testing.T) {
		duplicateRef := "same"
		failedID := domain.NewIDString()
		rows := []domain.WorkflowStepRun{
			{ID: domain.NewIDString(), WorkflowRunID: failedID, WorkflowStepID: stepA.ID, StepRef: duplicateRef, Status: domain.StepPending},
			{ID: domain.NewIDString(), WorkflowRunID: failedID, WorkflowStepID: stepB.ID, StepRef: duplicateRef, Status: domain.StepPending},
		}
		err := q.CreateRetryWorkflowRunBootstrap(ctx, scope, &domain.WorkflowRun{
			ID: failedID, WorkflowID: workflow.ID, ProjectID: projectID, WorkflowVersion: workflow.Version,
		}, rows, now, 0)
		require.Error(t, err)
		_, err = q.GetWorkflowRunScoped(ctx, scope, failedID)
		assert.ErrorIs(t, err, store.ErrWorkflowRunNotFound)
	})
}
