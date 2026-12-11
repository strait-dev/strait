//go:build integration

package queue_test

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

// TestPgQue_ClaimSaysWhetherABudgetCouldApply holds the contract the executor relies on to skip
// reading budgets: a claim marks a run NoCostBudget only when it found no cost budget of the
// run's project or organization.
func TestPgQue_ClaimSaysWhetherABudgetCouldApply(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	st := mustStore(t)

	claimOne := func(t *testing.T, projectID string) domain.JobRun {
		t.Helper()
		job := mustCreateJob(t, ctx, st, projectID)
		q := mustPgQueQueue(t)
		run := &domain.JobRun{ID: newID(), JobID: job.ID, ProjectID: job.ProjectID}
		require.NoError(t, q.Enqueue(ctx, run))
		var claimed []domain.JobRun
		require.Eventually(t, func() bool {
			var err error
			claimed, err = q.DequeueN(ctx, 1)
			require.NoError(t, err)
			return len(claimed) == 1
		}, 10*time.Second, 20*time.Millisecond)
		return claimed[0]
	}

	t.Run("USE-058 a run of a project with no budget is claimed marked free of budgets", func(t *testing.T) {
		mustClean(t, ctx)
		claimed := claimOne(t, testutil.ID("project-claim-no-budget"))
		assert.True(t, claimed.NoCostBudget)
		assert.NotZero(t, claimed.ClaimGeneration)
	})

	t.Run("USE-058 a project budget leaves the run unmarked so the executor reads the budgets", func(t *testing.T) {
		mustClean(t, ctx)
		projectID := testutil.ID("project-claim-budget")
		scope, err := store.NewProjectScope(projectID)
		require.NoError(t, err)
		_, err = st.UpsertCostBudget(ctx, scope, domain.CostBudget{
			ProjectID: projectID, Scope: domain.CostBudgetProject, Period: domain.CostPeriodDay,
			LimitMicroUSD: 1_000_000, OnBreach: domain.CostBudgetBlock,
		})
		require.NoError(t, err)

		claimed := claimOne(t, projectID)

		assert.False(t, claimed.NoCostBudget)
	})
}
