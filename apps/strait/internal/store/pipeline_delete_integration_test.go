//go:build integration

package store_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
)

func TestConform_DeletePipeline_DeletesTerminalRuns_PIPE027(t *testing.T) {
	watchPipelines(t)
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	projectID := testutil.ID("project-delete-pipeline-" + newID())
	wf := &domain.Pipeline{ID: newID(), ProjectID: projectID, Name: "delete-pipeline", Slug: "delete-pipeline-" + newID(), Enabled: true, Version: 1}
	require.NoError(t, q.CreatePipeline(ctx, wf))

	run := &domain.PipelineRun{ID: newID(), PipelineID: wf.ID, ProjectID: projectID, Status: domain.WfStatusCompleted, TriggeredBy: domain.TriggerManual}
	require.NoError(t, q.CreatePipelineRun(ctx,
		run))

	trigger := &domain.EventTrigger{
		ID:            newID(),
		EventKey:      "event-delete-pipeline-" + newID(),
		ProjectID:     projectID,
		SourceType:    "pipeline_step",
		PipelineRunID: run.ID,
		Status:        "received",
		TimeoutSecs:   300,
		RequestedAt:   time.Now().UTC(),
		ExpiresAt:     time.Now().UTC().Add(5 * time.Minute),
	}
	require.NoError(t, q.CreateEventTrigger(ctx,
		trigger))
	require.NoError(t, q.DeletePipeline(ctx, wf.
		ID))

	if _, err := q.GetPipeline(ctx, wf.ID); !errors.Is(err, store.ErrPipelineNotFound) {
		require.Failf(t, "test failure",

			"GetPipeline() error = %v, want ErrPipelineNotFound", err)
	}
	if _, err := q.GetPipelineRun(ctx, run.ID); !errors.Is(err, store.ErrPipelineRunNotFound) {
		require.Failf(t, "test failure",

			"GetPipelineRun() error = %v, want ErrPipelineRunNotFound", err)
	}
	gotTrigger, err := q.GetEventTriggerByEventKey(ctx, trigger.EventKey)
	require.NoError(t, err)
	require.Nil(t, gotTrigger)
}

func TestConform_DeletePipeline_RejectsActiveRuns(t *testing.T) {
	watchPipelines(t)
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	projectID := testutil.ID("project-delete-active-pipeline-" + newID())
	wf := &domain.Pipeline{ID: newID(), ProjectID: projectID, Name: "delete-active-pipeline", Slug: "delete-active-pipeline-" + newID(), Enabled: true, Version: 1}
	require.NoError(t, q.CreatePipeline(ctx, wf))

	run := &domain.PipelineRun{ID: newID(), PipelineID: wf.ID, ProjectID: projectID, Status: domain.WfStatusRunning, TriggeredBy: domain.TriggerManual}
	require.NoError(t, q.CreatePipelineRun(ctx,
		run))

	if err := q.DeletePipeline(ctx, wf.ID); !errors.Is(err, store.ErrPipelineHasActiveRuns) {
		require.Failf(t, "test failure",

			"DeletePipeline() error = %v, want ErrPipelineHasActiveRuns", err)
	}
	if _, err := q.GetPipeline(ctx, wf.ID); err != nil {
		require.Failf(t, "test failure",

			"GetPipeline() after rejected delete error = %v", err)
	}
}
