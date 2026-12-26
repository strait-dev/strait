//go:build integration

package store_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/testutil"
)

// Two edits of a pipeline read it, then write every setting. The second write must conflict or keep
// what the first one changed.
func TestUpdatePipeline_EditFromAnOldReadDoesNotUndoANewerEdit(t *testing.T) {
	ctx := context.Background()
	mustClean(t, ctx)
	q := mustStore(t)
	projectID := testutil.ID("project-lost-pipeline-update")

	pipeline := &domain.Pipeline{ProjectID: projectID, Name: "orders", Slug: "orders", Enabled: true}
	require.NoError(t, q.CreatePipeline(ctx, pipeline))

	disable, err := q.GetPipeline(ctx, pipeline.ID)
	require.NoError(t, err)
	describe, err := q.GetPipeline(ctx, pipeline.ID)
	require.NoError(t, err)

	disable.Enabled = false
	require.NoError(t, q.UpdatePipeline(ctx, disable))
	describe.Description = "edited"
	conflict := q.UpdatePipeline(ctx, describe)
	t.Logf("second edit: %v", conflict)

	stored, err := q.GetPipeline(ctx, pipeline.ID)
	require.NoError(t, err)
	assert.False(t, stored.Enabled, "the second edit turned the disabled pipeline back on")
}
