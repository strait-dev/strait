//go:build integration

package store_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"strait/internal/testutil"
)

func TestConform_CreatePipelineRunLabels(t *testing.T) {
	watchPipelines(t)
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	projectID := testutil.ID("project-wf-run-labels-create")
	wf := testutil.MustCreatePipeline(t, ctx, q, &testutil.PipelineOpts{
		ProjectID: new(projectID),
	})
	wfRun := testutil.MustCreatePipelineRun(t, ctx, q, wf.ID, &testutil.PipelineRunOpts{
		ProjectID: new(projectID),
	})

	labels := map[string]string{
		"env":    "production",
		"region": "us-east-1",
	}
	require.NoError(t, q.CreatePipelineRunLabels(ctx, wfRun.
		ID, labels))

	got, err := q.ListPipelineRunLabels(ctx, wfRun.ID)
	require.NoError(t, err)
	require.Len(t, got, 2)
	require.Equal(t, "production",

		got["env"])
	require.Equal(t, "us-east-1",

		got["region"])
}

func TestConform_CreatePipelineRunLabels_Upsert(t *testing.T) {
	watchPipelines(t)
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	projectID := testutil.ID("project-wf-run-labels-upsert")
	wf := testutil.MustCreatePipeline(t, ctx, q, &testutil.PipelineOpts{
		ProjectID: new(projectID),
	})
	wfRun := testutil.MustCreatePipelineRun(t, ctx, q, wf.ID, &testutil.PipelineRunOpts{
		ProjectID: new(projectID),
	})
	require.NoError(t, q.CreatePipelineRunLabels(ctx, wfRun.
		ID, map[string]string{"env": "staging"}))
	require.NoError(t, q.CreatePipelineRunLabels(ctx, wfRun.
		ID, map[string]string{"env": "production"}))

	// Upsert with new value.

	got, err := q.ListPipelineRunLabels(ctx, wfRun.ID)
	require.NoError(t, err)
	require.Equal(t, "production",

		got["env"])
}

func TestConform_CreatePipelineRunLabels_SameValueNoOpDoesNotRewrite(t *testing.T) {
	watchPipelines(t)
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	projectID := testutil.ID("project-wf-run-labels-no-op")
	wf := testutil.MustCreatePipeline(t, ctx, q, &testutil.PipelineOpts{
		ProjectID: new(projectID),
	})
	wfRun := testutil.MustCreatePipelineRun(t, ctx, q, wf.ID, &testutil.PipelineRunOpts{
		ProjectID: new(projectID),
	})
	require.NoError(t, q.CreatePipelineRunLabels(ctx, wfRun.
		ID, map[string]string{"env": "production"}))

	var xminBefore string
	require.NoError(t, testDB.
		Pool.QueryRow(ctx,
		`
		SELECT xmin::text
		FROM pipeline_run_labels
		WHERE pipeline_run_id = $1 AND label_key = $2`,

		wfRun.ID, "env").Scan(&xminBefore))
	require.NoError(t, q.CreatePipelineRunLabels(ctx, wfRun.
		ID, map[string]string{"env": "production"}))

	var xminAfterNoOp string
	require.NoError(t, testDB.
		Pool.QueryRow(ctx,
		`
		SELECT xmin::text
		FROM pipeline_run_labels
		WHERE pipeline_run_id = $1 AND label_key = $2`,

		wfRun.ID, "env").Scan(&xminAfterNoOp))
	require.Equal(t, xminBefore,

		xminAfterNoOp,
	)
	require.NoError(t, q.CreatePipelineRunLabels(ctx, wfRun.
		ID, map[string]string{"env": "staging"}))

	var xminAfterUpdate, labelValue string
	require.NoError(t, testDB.
		Pool.QueryRow(ctx,
		`
		SELECT xmin::text, label_value
		FROM pipeline_run_labels
		WHERE pipeline_run_id = $1 AND label_key = $2`,

		wfRun.ID,
		"env").Scan(&xminAfterUpdate,
		&labelValue,
	))
	require.Equal(t, "staging",

		labelValue,
	)
	require.NotEqual(t, xminBefore,

		xminAfterUpdate,
	)
}

func TestConform_CreatePipelineRunLabels_EmptyLabels(t *testing.T) {
	watchPipelines(t)
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)
	require.NoError(t, q.CreatePipelineRunLabels(ctx, newID(), map[string]string{}))

	// Should be a no-op.
}

func TestConform_ListPipelineRunLabels_Empty(t *testing.T) {
	watchPipelines(t)
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	got, err := q.ListPipelineRunLabels(ctx, newID())
	require.NoError(t, err)
	require.Empty(t, got)
}
