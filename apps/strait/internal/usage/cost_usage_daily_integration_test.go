//go:build integration

package usage_test

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/insights"
	"strait/internal/usage"
)

func newOrgProject(t *testing.T) (orgID, projectID string) {
	t.Helper()
	orgID, projectID = "org-"+uuid.NewString(), newProject()
	_, err := testDB.Pool.Exec(t.Context(), `INSERT INTO organizations (external_ref) VALUES ($1)`, orgID)
	require.NoError(t, err)
	_, err = testDB.Pool.Exec(t.Context(), `INSERT INTO projects (id, org_id, name) VALUES ($1, org_id_of($2), $3)`, projectID, orgID, "cost project")
	require.NoError(t, err)
	return orgID, projectID
}

// TestCostStoreUsageDaily pins that run cost lives in usage_daily: the recorder writes
// compute_cost there, budgets and the cost reads sum it, and nothing reads usage_records.
func TestCostStoreUsageDaily(t *testing.T) {
	ctx := context.Background()
	store := usage.NewCostPGStore(testDB.Pool)
	today := usage.Day(time.Now())

	t.Run("USE-052 a project with no projects row has no organization and no error", func(t *testing.T) {
		orgID, err := store.GetProjectOrgID(ctx, newProject())
		require.NoError(t, err)
		assert.Empty(t, orgID)
	})

	t.Run("USE-052 a recorded run cost lands in usage_daily as compute_cost", func(t *testing.T) {
		orgID, projectID := newOrgProject(t)
		rec := &usage.CostRecord{
			ID: uuid.NewString(), OrgID: orgID, ProjectID: projectID, PeriodDate: today,
			RunsCount: 1, ComputeCostMicro: 20, CreatedAt: time.Now(), UpdatedAt: time.Now(),
		}
		require.NoError(t, store.UpsertCostRecord(ctx, rec))
		require.NoError(t, store.UpsertCostRecord(ctx, rec))

		assert.Equal(t, int64(40), usedTotal(t, testDB.Pool, projectID, usage.MeterComputeCost))
		assert.Equal(t, int64(0), usedTotal(t, testDB.Pool, projectID, usage.MeterRuns),
			"the run count is metered when the run is created, not when its cost is recorded")
	})

	t.Run("a durable cost event is recorded once", func(t *testing.T) {
		orgID, projectID := newOrgProject(t)
		rec := &usage.CostRecord{
			ID: uuid.NewString(), OrgID: orgID, ProjectID: projectID, PeriodDate: today,
			ComputeCostMicro: 20, CreatedAt: time.Now(), UpdatedAt: time.Now(),
		}
		key := "idem-" + uuid.NewString()
		first, err := store.RecordCostEvent(ctx, rec, key, "http")
		require.NoError(t, err)
		second, err := store.RecordCostEvent(ctx, rec, key, "http")
		require.NoError(t, err)

		assert.True(t, first)
		assert.False(t, second)
		assert.Equal(t, int64(20), usedTotal(t, testDB.Pool, projectID, usage.MeterComputeCost))
	})

	t.Run("a budget sums compute_cost from the period start", func(t *testing.T) {
		orgID, projectID := newOrgProject(t)
		for _, day := range []time.Time{today.AddDate(0, 0, -40), today} {
			require.NoError(t, store.UpsertCostRecord(ctx, &usage.CostRecord{
				ID: uuid.NewString(), OrgID: orgID, ProjectID: projectID, PeriodDate: day,
				ComputeCostMicro: 100, CreatedAt: time.Now(), UpdatedAt: time.Now(),
			}))
		}
		spend, err := store.GetProjectPeriodSpend(ctx, projectID, today.AddDate(0, 0, -1))
		require.NoError(t, err)
		assert.Equal(t, int64(100), spend)
	})

	t.Run("the org cost read returns compute and token cost per project and day", func(t *testing.T) {
		orgID, projectID := newOrgProject(t)
		require.NoError(t, store.UpsertCostRecord(ctx, &usage.CostRecord{
			ID: uuid.NewString(), OrgID: orgID, ProjectID: projectID, PeriodDate: today,
			ComputeCostMicro: 60, UsageCostMicro: 7, CreatedAt: time.Now(), UpdatedAt: time.Now(),
		}))
		_, otherProject := newOrgProject(t)
		require.NoError(t, usage.PGStore{}.Add(ctx, testDB.Pool, otherProject, usage.MeterComputeCost, today, 999))

		records, err := store.GetOrgCostForPeriod(ctx, orgID, today.AddDate(0, 0, -1), today)
		require.NoError(t, err)
		require.Len(t, records, 1)
		assert.Equal(t, projectID, records[0].ProjectID)
		assert.Equal(t, int64(60), records[0].ComputeCostMicro)
		assert.Equal(t, int64(7), records[0].UsageCostMicro)
	})

	t.Run("the insights org list reads usage_daily", func(t *testing.T) {
		orgID, projectID := newOrgProject(t)
		require.NoError(t, usage.PGStore{}.Add(ctx, testDB.Pool, projectID, usage.MeterComputeCost, today, 5))

		ids, err := insights.NewPgStore(testDB.Pool).ListOrgIDsWithCost(ctx, today.AddDate(0, 0, -1))
		require.NoError(t, err)
		assert.Contains(t, ids, orgID)
	})
}
