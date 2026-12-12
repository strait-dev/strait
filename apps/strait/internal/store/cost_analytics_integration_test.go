//go:build integration

package store_test

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
)

func TestGetCostAnalytics_Empty(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	now := time.Now().UTC()
	// Short period (live path).
	result, err := q.GetCostAnalyticsScoped(ctx, scopedProject(testutil.ID("project-cost-analytics")), now.Add(-1*time.Hour), now)
	require.NoError(t, err)
	require.NotNil(t, result)
	require.EqualValues(t, 0, result.
		TotalSpendMicrousd,
	)
	require.Equal(t, 0, result.
		RunCount,
	)
}

func TestGetCostAnalytics_MaterializedPath(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	now := time.Now().UTC()
	// Long period (materialized path).
	result, err := q.GetCostAnalyticsScoped(ctx, scopedProject(testutil.ID("project-cost-analytics-mat")), now.Add(-48*time.Hour), now)
	require.NoError(t, err)
	require.NotNil(t, result)
}

func TestGetCostTrends_Live(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	now := time.Now().UTC()
	// Short period triggers live path.
	points, err := q.GetCostTrendsScoped(ctx, scopedProject(testutil.ID("project-cost-trends-live")), now.Add(-1*time.Hour), now)
	require.NoError(t, err)
	require.Empty(t, points)
}

func TestGetCostTrends_Materialized(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	now := time.Now().UTC()
	// Long period triggers materialized path.
	points, err := q.GetCostTrendsScoped(ctx, scopedProject(testutil.ID("project-cost-trends-mat")), now.Add(-48*time.Hour), now)
	require.NoError(t, err)
	require.Empty(t, points)
}

func TestGetTopCosts_Empty(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	now := time.Now().UTC()
	items, err := q.GetTopCostsScoped(ctx, scopedProject(testutil.ID("project-top-costs")), now.Add(-1*time.Hour), now, 10)
	require.NoError(t, err)
	require.Empty(t, items)
}

func TestAggregateCostStatsHourly(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	// Should succeed even with no data.
	hour := time.Now().UTC().Truncate(time.Hour)
	require.NoError(t, q.AggregateCostStatsHourly(ctx, hour))
}

func TestGetCostOutliers_Empty(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	now := time.Now().UTC()
	outliers, err := q.GetCostOutliersScoped(ctx, scopedProject(testutil.ID("project-cost-outliers")), now.Add(-1*time.Hour), now, 2.0)
	require.NoError(t, err)
	require.Empty(t, outliers)
}

// seedRunCosts runs a job once per amount and settles each amount as the price
// of its run.
func seedRunCosts(t *testing.T, ctx context.Context, q *store.Queries, projectID, mode string, job *domain.Job, amounts ...int64) []string {
	t.Helper()
	runIDs := make([]string, 0, len(amounts))
	for _, amount := range amounts {
		run := testutil.BuildRun(job, nil)
		require.NoError(t, q.CreateRun(ctx, run))
		recorded, err := q.SettleCost(ctx, scopedProject(projectID), domain.CostCharge{
			Key: uuid.NewString(), RunID: run.ID, ExecutionMode: mode, AmountMicroUSD: amount, At: time.Now().UTC(),
		})
		require.NoError(t, err)
		require.True(t, recorded)
		runIDs = append(runIDs, run.ID)
	}
	return runIDs
}

func TestCostRankingsFromRecordedRunCosts(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	projectID, otherID := testutil.ID("project-cost-ranking"), testutil.ID("project-cost-ranking-other")
	steady := testutil.MustCreateJob(t, ctx, q, &testutil.JobOpts{ProjectID: &projectID})
	spiky := testutil.MustCreateJob(t, ctx, q, &testutil.JobOpts{ProjectID: &projectID})
	other := testutil.MustCreateJob(t, ctx, q, &testutil.JobOpts{ProjectID: &otherID})
	seedRunCosts(t, ctx, q, projectID, "http", steady, 5000, 5000)
	spikyRuns := seedRunCosts(t, ctx, q, projectID, "http", spiky, 100, 100, 100, 100, 100, 1000)
	// Neither a cost a run reported about itself nor another project's counts.
	seedRunCosts(t, ctx, q, projectID, domain.CostExecutionModeReported, spiky, 1_000_000)
	seedRunCosts(t, ctx, q, otherID, "http", other, 100, 100, 100, 100, 100, 1_000_000)
	from, to := time.Now().UTC().Add(-time.Hour), time.Now().UTC().Add(time.Hour)

	t.Run("INS-121 top costs ranks the project's jobs by what their runs were charged", func(t *testing.T) {
		items, err := q.GetTopCostsScoped(ctx, scopedProject(projectID), from, to, 10)
		require.NoError(t, err)
		assert.Equal(t, []store.TopCostItem{
			{ID: steady.ID, Name: steady.Slug, ItemType: "job", CostMicrousd: 10_000, RunCount: 2},
			{ID: spiky.ID, Name: spiky.Slug, ItemType: "job", CostMicrousd: 1_500, RunCount: 6},
		}, items)

		first, err := q.GetTopCostsScoped(ctx, scopedProject(projectID), from, to, 1)
		require.NoError(t, err)
		require.Len(t, first, 1)
		assert.Equal(t, steady.ID, first[0].ID)

		later, err := q.GetTopCostsScoped(ctx, scopedProject(projectID), to, to.Add(time.Hour), 10)
		require.NoError(t, err)
		assert.Empty(t, later)
	})

	t.Run("INS-122 cost outliers are the runs far above their job's average", func(t *testing.T) {
		outliers, err := q.GetCostOutliersScoped(ctx, scopedProject(projectID), from, to, 2)
		require.NoError(t, err)
		require.Len(t, outliers, 1)
		got := outliers[0]
		assert.Equal(t, spikyRuns[5], got.RunID)
		assert.Equal(t, spiky.ID, got.JobID)
		assert.EqualValues(t, 1000, got.CostMicrousd)
		assert.InDelta(t, 250, got.AvgCostMicrousd, 0.001)
		assert.InDelta(t, 335.41, got.StddevMicrousd, 0.01)
		assert.InDelta(t, 2.236, got.DeviationsAbove, 0.001)

		none, err := q.GetCostOutliersScoped(ctx, scopedProject(projectID), from, to, 3)
		require.NoError(t, err)
		assert.Empty(t, none)
	})
}
