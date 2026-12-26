//go:build integration

package store_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/dispatch"
	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
)

func healthRowVersion(t *testing.T, ctx context.Context, endpoint string) (xmin string, updatedAt time.Time) {
	t.Helper()
	require.NoError(t, testDB.Pool.QueryRow(ctx,
		`SELECT xmin::text, updated_at FROM endpoint_health_scores WHERE endpoint_url = $1`, endpoint,
	).Scan(&xmin, &updatedAt))
	return xmin, updatedAt
}

func mustProjectScope(t *testing.T, projectID string) store.ProjectScope {
	t.Helper()
	scope, err := store.NewProjectScope(projectID)
	require.NoError(t, err)
	return scope
}

func TestINS046_HealthScoreIsSavedOnlyWhenAValueChanged(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	t.Run("INS-046 an upsert with the same values writes no new row version", func(t *testing.T) {
		score := &domain.EndpointHealthScore{
			EndpointURL: dispatch.EndpointKey(testutil.ID("health-project"), "", "https://example.com/ins-046-same"), HealthScore: 90, SuccessRate: 0.98,
			TimeoutRate: 0.01, ErrorRate: 0.01, LatencyScore: 0.95, TotalRequests: 50, LastLatencyMs: 80,
		}
		require.NoError(t, q.UpsertEndpointHealthScore(ctx, score))
		xminBefore, updatedBefore := healthRowVersion(t, ctx, score.EndpointURL)

		time.Sleep(20 * time.Millisecond)
		require.NoError(t, q.UpsertEndpointHealthScore(ctx, score))

		xminAfter, updatedAfter := healthRowVersion(t, ctx, score.EndpointURL)
		assert.Equal(t, xminBefore, xminAfter, "no write means the same row version")
		assert.True(t, updatedBefore.Equal(updatedAfter), "updated_at must not move")
	})

	t.Run("INS-046 a changed value writes the row", func(t *testing.T) {
		score := &domain.EndpointHealthScore{
			EndpointURL: dispatch.EndpointKey(testutil.ID("health-project"), "", "https://example.com/ins-046-changed"), HealthScore: 90, SuccessRate: 0.98,
			LatencyScore: 0.95, TotalRequests: 50, LastLatencyMs: 80,
		}
		require.NoError(t, q.UpsertEndpointHealthScore(ctx, score))
		xminBefore, updatedBefore := healthRowVersion(t, ctx, score.EndpointURL)

		time.Sleep(20 * time.Millisecond)
		score.ErrorRate = 0.2
		require.NoError(t, q.UpsertEndpointHealthScore(ctx, score))

		xminAfter, updatedAfter := healthRowVersion(t, ctx, score.EndpointURL)
		assert.NotEqual(t, xminBefore, xminAfter)
		assert.True(t, updatedAfter.After(updatedBefore))
		got, err := q.GetEndpointHealthScore(ctx, score.EndpointURL)
		require.NoError(t, err)
		assert.InDelta(t, 0.2, got.ErrorRate, 1e-9)
	})
}

func TestINS041_FailureThatIsNotATimeoutLeavesTimeoutRateAlone(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	record := func(endpoint string, success, timeout, errored float64) {
		t.Helper()
		_, err := q.AtomicRecordHealthResult(ctx, endpoint, success, timeout, errored, 0.0, 0.5, 0.5, 0.3, 0.2, 10)
		require.NoError(t, err)
	}

	t.Run("INS-041 an HTTP 500 raises error_rate and not timeout_rate", func(t *testing.T) {
		endpoint := dispatch.EndpointKey(testutil.ID("health-project"), "", "https://example.com/ins-041-500")
		record(endpoint, 0, 0, 1)
		got, err := q.GetEndpointHealthScore(ctx, endpoint)
		require.NoError(t, err)
		assert.InDelta(t, 0.0, got.TimeoutRate, 1e-9)
		assert.InDelta(t, 0.5, got.ErrorRate, 1e-9)
	})

	t.Run("INS-041 a timeout raises timeout_rate and not error_rate", func(t *testing.T) {
		endpoint := dispatch.EndpointKey(testutil.ID("health-project"), "", "https://example.com/ins-041-timeout")
		record(endpoint, 0, 1, 0)
		got, err := q.GetEndpointHealthScore(ctx, endpoint)
		require.NoError(t, err)
		assert.InDelta(t, 0.5, got.TimeoutRate, 1e-9)
		assert.InDelta(t, 0.0, got.ErrorRate, 1e-9)
	})

	t.Run("INS-041 both failure kinds lower the composite score the same way", func(t *testing.T) {
		record(dispatch.EndpointKey(testutil.ID("health-project"), "", "https://example.com/ins-041-a"), 0, 0, 1)
		record(dispatch.EndpointKey(testutil.ID("health-project"), "", "https://example.com/ins-041-b"), 0, 1, 0)
		a, err := q.GetEndpointHealthScore(ctx, dispatch.EndpointKey(testutil.ID("health-project"), "", "https://example.com/ins-041-a"))
		require.NoError(t, err)
		b, err := q.GetEndpointHealthScore(ctx, dispatch.EndpointKey(testutil.ID("health-project"), "", "https://example.com/ins-041-b"))
		require.NoError(t, err)
		assert.InDelta(t, b.HealthScore, a.HealthScore, 1e-9)
		assert.Less(t, a.HealthScore, 100.0)
	})
}

func TestINS052_JobHealthStatsForAWindow(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	t.Run("INS-052 ten runs in 24 h give total, success rate, p95 and p99", func(t *testing.T) {
		job := mustCreateJob(t, ctx, q, testutil.ID("project-ins-052"))
		now := time.Now().UTC()
		// Durations 1..10 seconds; runs 1-8 complete and 9-10 fail.
		for i := 1; i <= 10; i++ {
			status := domain.RunStateCompleted
			if i > 8 {
				status = domain.RunStateFailed
			}
			started := now.Add(-time.Duration(i) * time.Hour).Add(-time.Duration(i) * time.Second)
			finished := started.Add(time.Duration(i) * time.Second)
			_, err := testDB.Pool.Exec(ctx, `
				INSERT INTO runs (id, definition_id, project_id, state, attempt, payload, triggered_by, created_at, started_at, finished_at, failure_reason)
				VALUES ($1, $2, $3, $4, 1, '{}'::jsonb, 'manual', $5, $5, $6, $7)`,
				newID(), job.ID, job.ProjectID, status, started, finished, testutil.FailureReasonFor(status))
			require.NoError(t, err)
		}
		// A run outside the window must not count.
		_, err := testDB.Pool.Exec(ctx, `
			INSERT INTO runs (id, definition_id, project_id, state, attempt, payload, triggered_by, created_at, started_at, finished_at)
			VALUES ($1, $2, $3, 'completed', 1, '{}'::jsonb, 'manual', $4, $4, $4)`,
			newID(), job.ID, job.ProjectID, now.Add(-48*time.Hour))
		require.NoError(t, err)

		require.NoError(t, testutil.RollUpRuns(ctx, testDB.Pool))
		stats, err := q.GetJobHealthStats(ctx, job.ID, now.Add(-24*time.Hour))
		require.NoError(t, err)
		assert.Equal(t, 10, stats.TotalRuns)
		assert.Equal(t, 8, stats.CompletedRuns)
		assert.InDelta(t, 80.0, stats.SuccessRate, 1e-6)
		assert.InDelta(t, 9.55, stats.P95DurationSecs, 1e-6)
		assert.InDelta(t, 9.91, stats.P99DurationSecs, 1e-6)
	})
}
