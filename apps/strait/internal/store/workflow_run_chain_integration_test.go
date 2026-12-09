//go:build integration

package store_test

import (
	"context"
	"testing"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestChainedWorkflowRunIsCreatedOncePerSourceRun holds RUNS-236 for a chained workflow: whatever
// order two starts of the same end take, the database refuses the second run.
func TestChainedWorkflowRunIsCreatedOncePerSourceRun(t *testing.T) {
	ctx := context.Background()
	require.NoError(t, testDB.CleanTables(ctx))
	q := store.New(testDB.Pool)
	project := testutil.ID("project-chain-source")
	slug := "chain-source-workflow"
	wf := testutil.MustCreateWorkflow(t, ctx, q, &testutil.WorkflowOpts{ProjectID: &project, Slug: &slug})
	otherSlug := "chain-source-other"
	other := testutil.MustCreateWorkflow(t, ctx, q, &testutil.WorkflowOpts{ProjectID: &project, Slug: &otherSlug})

	create := func(workflowID, triggeredBy, source string) error {
		return q.CreateWorkflowRun(ctx, &domain.WorkflowRun{
			WorkflowID: workflowID, ProjectID: project, TriggeredBy: triggeredBy,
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

	t.Run("RUNS-236 another source run, another workflow and another trigger are not refused", func(t *testing.T) {
		source := testutil.ID("source-run-2")
		require.NoError(t, create(wf.ID, domain.TriggerJobCompletion, source))
		require.NoError(t, create(other.ID, domain.TriggerJobCompletion, source))
		require.NoError(t, create(wf.ID, domain.TriggerJobCompletion, testutil.ID("source-run-3")))
		require.NoError(t, create(wf.ID, domain.TriggerManual, source))
		require.NoError(t, create(wf.ID, domain.TriggerManual, source), "a tag of a run that no chain started is only a tag")
	})
}
