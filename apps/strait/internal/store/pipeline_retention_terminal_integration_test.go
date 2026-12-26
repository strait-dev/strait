//go:build integration

package store_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
)

// RUNS-258: every final state of a pipeline run ages out, and an undo under way holds it.
func TestConform_DeleteRetainedPipelineRuns_IncludesAllTerminalStatuses(t *testing.T) {
	watchPipelines(t)
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	projectID := testutil.ID("project-wf-retention-terminal-" + newID())
	wf := &domain.Pipeline{ID: newID(), ProjectID: projectID, Name: "wf-retention-terminal", Slug: "wf-retention-terminal-" + newID(), Enabled: true, Version: 1}
	require.NoError(t, q.CreatePipeline(ctx, wf))

	oldFinishedAt := time.Now().UTC().Add(-72 * time.Hour)
	terminalStatuses := []domain.PipelineRunStatus{
		domain.WfStatusTimedOut,
		domain.WfStatusFailed,
		domain.WfStatusCanceled,
	}
	deletedIDs := make([]string, 0, len(terminalStatuses))
	for _, status := range terminalStatuses {
		run := &domain.PipelineRun{ID: newID(), PipelineID: wf.ID, ProjectID: projectID, Status: status, TriggeredBy: domain.TriggerManual}
		if status == domain.WfStatusFailed {
			run.FailureReason = domain.FailureReasonJobError
		}
		require.NoError(t, q.CreatePipelineRun(ctx,
			run))

		if _, err := testDB.Pool.Exec(ctx, `UPDATE runs SET finished_at = $1 WHERE id = $2`, oldFinishedAt, run.ID); err != nil {
			require.Failf(t, "test failure",

				"set finished_at for %s: %v", status, err)
		}
		deletedIDs = append(deletedIDs, run.ID)
	}

	active := &domain.PipelineRun{ID: newID(), PipelineID: wf.ID, ProjectID: projectID, Status: domain.WfStatusFailed, FailureReason: domain.FailureReasonJobError, TriggeredBy: domain.TriggerManual}
	require.NoError(t, q.CreatePipelineRun(ctx,
		active))

	if _, err := testDB.Pool.Exec(ctx, `UPDATE runs SET finished_at = $1, undo_state = 'running' WHERE id = $2`, oldFinishedAt, active.ID); err != nil {
		require.Failf(t, "test failure",

			"set finished_at for the run being undone: %v", err)
	}

	deleted, err := q.DeleteRetainedPipelineRuns(ctx, scopedProject(projectID), time.Now().UTC().Add(-24*time.Hour), 100)
	require.NoError(t, err)
	require.Equal(t, int64(
		len(deletedIDs)), deleted,
	)

	for _, id := range deletedIDs {
		_, err := q.GetPipelineRun(ctx, id)
		require.ErrorIs(t, err, store.
			ErrPipelineRunNotFound)
	}
	if _, err := q.GetPipelineRun(ctx, active.ID); err != nil {
		require.Failf(t, "test failure",

			"GetPipelineRun(active undo) error = %v", err)
	}
}
