//go:build integration

package store_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
)

// TestChainedPipelineRunIsCreatedOncePerSourceRun holds RUNS-236 for a chained pipeline: whatever
// order two starts of the same end take, the database refuses the second run.
func TestChainedPipelineRunIsCreatedOncePerSourceRun(t *testing.T) {
	ctx := context.Background()
	require.NoError(t, testDB.CleanTables(ctx))
	q := store.New(testDB.Pool)
	project := testutil.ID("project-chain-source")
	slug := "chain-source-pipeline"
	wf := testutil.MustCreatePipeline(t, ctx, q, &testutil.PipelineOpts{ProjectID: &project, Slug: &slug})
	otherSlug := "chain-source-other"
	other := testutil.MustCreatePipeline(t, ctx, q, &testutil.PipelineOpts{ProjectID: &project, Slug: &otherSlug})

	create := func(pipelineID, triggeredBy, source string) error {
		return q.CreatePipelineRun(ctx, &domain.PipelineRun{
			PipelineID: pipelineID, ProjectID: project, TriggeredBy: triggeredBy,
			Tags: map[string]string{domain.ChainTagSourceRun: source},
		})
	}

	t.Run("RUNS-236 a second chained run of the same source run is refused", func(t *testing.T) {
		source := testutil.ID("source-run-1")
		require.NoError(t, create(wf.ID, domain.TriggerJobCompletion, source))
		require.ErrorIs(t, create(wf.ID, domain.TriggerJobCompletion, source), domain.ErrChainAlreadyStarted)
		assert.ErrorIs(t, create(wf.ID, domain.TriggerJobFailure, source), domain.ErrChainAlreadyStarted,
			"a failure chain and a success chain of one run are one chain")
	})

	t.Run("RUNS-236 another source run, another pipeline and another trigger are not refused", func(t *testing.T) {
		source := testutil.ID("source-run-2")
		require.NoError(t, create(wf.ID, domain.TriggerJobCompletion, source))
		require.NoError(t, create(other.ID, domain.TriggerJobCompletion, source))
		require.NoError(t, create(wf.ID, domain.TriggerJobCompletion, testutil.ID("source-run-3")))
		require.NoError(t, create(wf.ID, domain.TriggerManual, source))
		require.NoError(t, create(wf.ID, domain.TriggerManual, source), "a tag of a run that no chain started is only a tag")
	})
}
