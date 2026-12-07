//go:build integration

package store_test

import (
	"context"
	"testing"

	"strait/internal/testutil"

	"github.com/stretchr/testify/require"
)

func TestCreateJob_WithNewColumns(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	job := baseJob(newID(), testutil.ID("project-job-new-cols"))
	job.MaxConcurrencyPerKey = 5
	job.DefaultRunMetadata = map[string]string{"env": "prod"}
	require.NoError(t, q.CreateJob(ctx,
		job))

	got, err := q.GetJob(ctx, job.ID)
	require.NoError(t, err)

	assertJobEqual(t, job, got)
	require.EqualValues(t, 5, got.
		MaxConcurrencyPerKey,
	)
	require.NotNil(t, got.DefaultRunMetadata)
	require.Equal(t, "prod",

		got.DefaultRunMetadata["env"])

}

func TestUpdateJob_NewColumns(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	job := baseJob(newID(), testutil.ID("project-update-new-cols"))
	require.NoError(t, q.CreateJob(ctx,
		job))

	// Verify zero-valued defaults after initial create.
	got, err := q.GetJob(ctx, job.ID)
	require.NoError(t, err)
	require.EqualValues(t, 0, got.
		MaxConcurrencyPerKey,
	)
	require.Len(t, got.DefaultRunMetadata,

		0)

	// Set the new columns and update.
	job.MaxConcurrencyPerKey = 3
	job.DefaultRunMetadata = map[string]string{"region": "us-east-1", "tier": "premium"}
	require.NoError(t, q.UpdateJob(ctx, scopedProject(job.ProjectID), job))

	got, err = q.GetJob(ctx, job.ID)
	require.NoError(t, err)
	require.EqualValues(t, 3, got.
		MaxConcurrencyPerKey,
	)
	require.Len(t, got.DefaultRunMetadata,

		2)
	require.Equal(t, "us-east-1",

		got.
			DefaultRunMetadata["region"])
	require.Equal(t, "premium",

		got.DefaultRunMetadata["tier"])

}

func TestUpdateJob_ClearNewColumns(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	job := baseJob(newID(), testutil.ID("project-clear-new-cols"))
	job.MaxConcurrencyPerKey = 10
	job.DefaultRunMetadata = map[string]string{"source": "test"}
	require.NoError(t, q.CreateJob(ctx,
		job))

	// Clear all new columns.
	job.MaxConcurrencyPerKey = 0
	job.DefaultRunMetadata = nil
	require.NoError(t, q.UpdateJob(ctx, scopedProject(job.ProjectID), job))

	got, err := q.GetJob(ctx, job.ID)
	require.NoError(t, err)
	require.EqualValues(t, 0, got.
		MaxConcurrencyPerKey,
	)
	require.Len(t, got.DefaultRunMetadata,

		0)

}
