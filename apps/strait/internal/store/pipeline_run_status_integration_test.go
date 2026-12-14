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

func TestUpdatePipelineRunStatus_RunNotFound_ReturnsErrPipelineRunNotFound(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	nonExistentID := newID()
	err := q.UpdatePipelineRunStatus(ctx, nonExistentID, domain.WfStatusPending, domain.WfStatusRunning, nil)
	assert.ErrorIs(t, err, store.ErrPipelineRunNotFound,
		"expected ErrPipelineRunNotFound for missing run, got: %v", err)
}

func TestUpdatePipelineRunStatus_WrongFromStatus_ReturnsConflictError(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	projectID := testutil.ID("project-wf-run-status-conflict-" + newID())
	wf := &domain.Pipeline{
		ID:        newID(),
		ProjectID: projectID,
		Name:      "wf-run-status-conflict",
		Slug:      "wf-run-status-conflict-" + newID(),
		Enabled:   true,
		Version:   1,
	}
	require.NoError(t, q.CreatePipeline(ctx, wf))

	run := &domain.PipelineRun{
		ID:          newID(),
		PipelineID:  wf.ID,
		ProjectID:   projectID,
		TriggeredBy: domain.TriggerManual,
	}
	require.NoError(t, q.CreatePipelineRun(ctx, run))
	// run is now in WfStatusPending

	// Attempt transition from WfStatusRunning (wrong) to WfStatusCompleted; run is actually pending.
	err := q.UpdatePipelineRunStatus(ctx, run.ID, domain.WfStatusRunning, domain.WfStatusCompleted, map[string]any{
		"finished_at": time.Now().UTC(),
	})
	require.Error(t, err, "expected an error when from status does not match actual status")
	assert.NotErrorIs(t, err, store.ErrPipelineRunNotFound,
		"conflict error must not be ErrPipelineRunNotFound, got: %v", err)
}

func TestUpdatePipelineRunStatus_AlreadyInTargetStatus_ReturnsNil(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	projectID := testutil.ID("project-wf-run-status-idempotent-" + newID())
	wf := &domain.Pipeline{
		ID:        newID(),
		ProjectID: projectID,
		Name:      "wf-run-status-idempotent",
		Slug:      "wf-run-status-idempotent-" + newID(),
		Enabled:   true,
		Version:   1,
	}
	require.NoError(t, q.CreatePipeline(ctx, wf))

	run := &domain.PipelineRun{
		ID:          newID(),
		PipelineID:  wf.ID,
		ProjectID:   projectID,
		TriggeredBy: domain.TriggerManual,
	}
	require.NoError(t, q.CreatePipelineRun(ctx, run))
	// run is now in WfStatusPending

	// Transition pending -> running.
	require.NoError(t, q.UpdatePipelineRunStatus(ctx, run.ID, domain.WfStatusPending, domain.WfStatusRunning, map[string]any{
		"started_at": time.Now().UTC(),
	}))

	// Call again with the same from=pending, to=running; the run is already running,
	// so from does not match, but to matches the current state. The store should return nil (idempotent).
	err := q.UpdatePipelineRunStatus(ctx, run.ID, domain.WfStatusPending, domain.WfStatusRunning, map[string]any{
		"started_at": time.Now().UTC(),
	})
	assert.NoError(t, err, "expected nil when run is already in the target status (idempotent)")
}
