//go:build integration

package store_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"strait/internal/store"
	"strait/internal/testutil"
)

// All analytics_extended.go methods are Postgres fallback stubs that return empty results.
// They are designed as no-op placeholders since ClickHouse is the primary data source.
// We verify each returns the expected empty value without error.

func TestGetRunTimeline_INS004(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)

	now := time.Now().UTC()
	result, err := q.GetRunTimeline(ctx, testutil.ID("project-analytics"), now.Add(-1*time.Hour), now, "1h")
	require.NoError(t, err)
	require.Empty(t, result)
}

func TestGetRunDurationDistribution_INS005(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)

	now := time.Now().UTC()
	result, err := q.GetRunDurationDistribution(ctx, testutil.ID("project-analytics"), now.Add(-1*time.Hour), now)
	require.NoError(t, err)
	require.Empty(t, result)
}

func TestGetRunFailureReasons(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)

	now := time.Now().UTC()
	result, err := q.GetRunFailureReasons(ctx, testutil.ID("project-analytics"), now.Add(-1*time.Hour), now, 10)
	require.NoError(t, err)
	require.Empty(t, result)
}

func TestGetRunSummary(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)

	now := time.Now().UTC()
	result, err := q.GetRunSummary(ctx, testutil.ID("project-analytics"), now.Add(-1*time.Hour), now)
	require.NoError(t, err)
	require.NotNil(t, result)
}

func TestGetRunsByTrigger_INS006(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)

	now := time.Now().UTC()
	result, err := q.GetRunsByTrigger(ctx, testutil.ID("project-analytics"), now.Add(-1*time.Hour), now)
	require.NoError(t, err)
	require.Empty(t, result)
}

func TestGetJobHistory_INS007(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)

	now := time.Now().UTC()
	result, err := q.GetJobHistory(ctx, testutil.ID("project-analytics"), testutil.ID("job-1"), now.Add(-1*time.Hour), now, "1h")
	require.NoError(t, err)
	require.Empty(t, result)
}

func TestGetJobComparison(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)

	now := time.Now().UTC()
	result, err := q.GetJobComparison(ctx, testutil.ID("project-analytics"), []string{testutil.ID("job-1")}, now.Add(-1*time.Hour), now)
	require.NoError(t, err)
	require.Empty(t, result)
}

func TestGetJobReliability(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)

	now := time.Now().UTC()
	result, err := q.GetJobReliability(ctx, testutil.ID("project-analytics"), now.Add(-1*time.Hour), now, 10)
	require.NoError(t, err)
	require.Empty(t, result)
}

func TestGetRunsByVersion(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)

	now := time.Now().UTC()
	result, err := q.GetRunsByVersion(ctx, testutil.ID("project-analytics"), testutil.ID("job-1"), now.Add(-1*time.Hour), now)
	require.NoError(t, err)
	require.Empty(t, result)
}

func TestGetJobCostRanking_INS008(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)

	now := time.Now().UTC()
	result, err := q.GetJobCostRanking(ctx, testutil.ID("project-analytics"), now.Add(-1*time.Hour), now, 10)
	require.NoError(t, err)
	require.Empty(t, result)
}

func TestGetTopFailingJobs(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)

	now := time.Now().UTC()
	result, err := q.GetTopFailingJobs(ctx, testutil.ID("project-analytics"), now.Add(-1*time.Hour), now, 10)
	require.NoError(t, err)
	require.Empty(t, result)
}

func TestGetTagSummary_INS009(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)

	now := time.Now().UTC()
	result, err := q.GetTagSummary(ctx, testutil.ID("project-analytics"), now.Add(-1*time.Hour), now, 10)
	require.NoError(t, err)
	require.Empty(t, result)
}

func TestGetTopFailingTags(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)

	now := time.Now().UTC()
	result, err := q.GetTopFailingTags(ctx, testutil.ID("project-analytics"), now.Add(-1*time.Hour), now, 10)
	require.NoError(t, err)
	require.Empty(t, result)
}

func TestGetTagCost(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)

	now := time.Now().UTC()
	result, err := q.GetTagCost(ctx, testutil.ID("project-analytics"), now.Add(-1*time.Hour), now, 10)
	require.NoError(t, err)
	require.Empty(t, result)
}

func TestGetWorkflowStepDurations(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)

	now := time.Now().UTC()
	result, err := q.GetWorkflowStepDurations(ctx, testutil.ID("project-analytics"), testutil.ID("wf-1"), now.Add(-1*time.Hour), now)
	require.NoError(t, err)
	require.Empty(t, result)
}

func TestGetWorkflowCompletionRates(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)

	now := time.Now().UTC()
	result, err := q.GetWorkflowCompletionRates(ctx, testutil.ID("project-analytics"), now.Add(-1*time.Hour), now, "1h")
	require.NoError(t, err)
	require.Empty(t, result)
}

func TestGetWorkflowSummary(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)

	now := time.Now().UTC()
	result, err := q.GetWorkflowSummary(ctx, testutil.ID("project-analytics"), now.Add(-1*time.Hour), now)
	require.NoError(t, err)
	require.NotNil(t, result)
}

func TestGetWebhookDeliveryStats_INS011(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)

	now := time.Now().UTC()
	result, err := q.GetWebhookDeliveryStats(ctx, testutil.ID("project-analytics"), now.Add(-1*time.Hour), now)
	require.NoError(t, err)
	require.Empty(t, result)
}

func TestGetWebhookEndpointHealth(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)

	now := time.Now().UTC()
	result, err := q.GetWebhookEndpointHealth(ctx, testutil.ID("project-analytics"), now.Add(-1*time.Hour), now, "1h")
	require.NoError(t, err)
	require.Empty(t, result)
}

func TestGetTopFailingWebhooks(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)

	now := time.Now().UTC()
	result, err := q.GetTopFailingWebhooks(ctx, testutil.ID("project-analytics"), now.Add(-1*time.Hour), now, 10)
	require.NoError(t, err)
	require.Empty(t, result)
}

func TestGetEventVolume(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)

	now := time.Now().UTC()
	result, err := q.GetEventVolume(ctx, testutil.ID("project-analytics"), now.Add(-1*time.Hour), now, "1h")
	require.NoError(t, err)
	require.Empty(t, result)
}

func TestGetEventLatency(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)

	now := time.Now().UTC()
	result, err := q.GetEventLatency(ctx, testutil.ID("project-analytics"), now.Add(-1*time.Hour), now)
	require.NoError(t, err)
	require.NotNil(t, result)
}

func TestGetCostForecast(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)

	now := time.Now().UTC()
	result, err := q.GetCostForecast(ctx, testutil.ID("project-analytics"), now.Add(-1*time.Hour), now)
	require.NoError(t, err)
	require.NotNil(t, result)
}

func TestGetCostByTrigger_INS003(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)

	now := time.Now().UTC()
	result, err := q.GetCostByTrigger(ctx, testutil.ID("project-analytics"), now.Add(-1*time.Hour), now)
	require.NoError(t, err)
	require.Empty(t, result)
}

// Ensure unused import is referenced.
var _ = store.New
