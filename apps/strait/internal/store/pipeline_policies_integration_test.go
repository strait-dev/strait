//go:build integration

package store_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/testutil"
)

func TestConform_UpsertPipelinePolicy(t *testing.T) {
	watchPipelines(t)
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	policy := &domain.PipelinePolicy{
		ProjectID:                testutil.ID("project-pipeline-policy"),
		MaxFanOut:                10,
		MaxDepth:                 5,
		ForbiddenStepTypes:       []string{"dangerous"},
		RequireApprovalForDeploy: true,
	}
	require.NoError(t, q.UpsertPipelinePolicy(ctx,
		policy))
	require.NotEmpty(t, policy.ID)
	require.False(t, policy.
		CreatedAt.
		IsZero())

	got, err := q.GetPipelinePolicyByProjectScoped(ctx, scopedProject(testutil.ID("project-pipeline-policy")))
	require.NoError(t, err)
	require.NotNil(t, got)
	require.Equal(t, 10, got.
		MaxFanOut,
	)
	require.Equal(t, 5, got.
		MaxDepth)
	require.True(t, got.RequireApprovalForDeploy)
	require.False(t, len(got.
		ForbiddenStepTypes,
	) !=
		1 || got.
		ForbiddenStepTypes[0] !=
		"dangerous",
	)
}

func TestConform_UpsertPipelinePolicy_Update(t *testing.T) {
	watchPipelines(t)
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	policy := &domain.PipelinePolicy{
		ProjectID: testutil.ID("project-pipeline-policy-update"),
		MaxFanOut: 5,
		MaxDepth:  3,
	}
	require.NoError(t, q.UpsertPipelinePolicy(ctx,
		policy))

	initialID := policy.ID
	initialUpdatedAt := policy.UpdatedAt
	var xminBeforeNoop string
	require.NoError(t, testDB.
		Pool.QueryRow(ctx,
		`
		SELECT xmin::text
		FROM pipeline_policies
		WHERE project_id = $1`,

		testutil.ID("project-pipeline-policy-update"),
	).Scan(&xminBeforeNoop))

	same := &domain.PipelinePolicy{
		ProjectID: testutil.ID("project-pipeline-policy-update"),
		MaxFanOut: 5,
		MaxDepth:  3,
	}
	require.NoError(t, q.UpsertPipelinePolicy(ctx,
		same))

	var xminAfterNoop string
	require.NoError(t, testDB.
		Pool.QueryRow(ctx,
		`
		SELECT xmin::text
		FROM pipeline_policies
		WHERE project_id = $1`,

		testutil.ID("project-pipeline-policy-update"),
	).Scan(&xminAfterNoop))
	require.Equal(t, xminBeforeNoop,

		xminAfterNoop,
	)
	require.Equal(t, initialID,

		same.
			ID)
	require.True(t, same.UpdatedAt.
		Equal(initialUpdatedAt))

	// Update.
	updated := &domain.PipelinePolicy{
		ProjectID: testutil.ID("project-pipeline-policy-update"),
		MaxFanOut: 20,
		MaxDepth:  10,
	}
	require.NoError(t, q.UpsertPipelinePolicy(ctx,
		updated),
	)

	got, err := q.GetPipelinePolicyByProjectScoped(ctx, scopedProject(testutil.ID("project-pipeline-policy-update")))
	require.NoError(t, err)
	require.Equal(t, 20, got.
		MaxFanOut,
	)
	require.Equal(t, 10, got.
		MaxDepth,
	)
}

func TestConform_GetPipelinePolicyByProject_NotFound(t *testing.T) {
	watchPipelines(t)
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	got, err := q.GetPipelinePolicyByProjectScoped(ctx, scopedProject(testutil.ID("nonexistent-project")))
	require.NoError(t, err)
	require.Nil(t, got)
}
