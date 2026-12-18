//go:build integration

package insights_test

import (
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/insights"
	"strait/internal/store"
)

// INS-086: the Insights module owns cost anomalies and finds them in the meters of usage_daily. It sees every
// project of the organization and no other's.
func TestINS086_CostAnomaliesComeFromUsageDaily(t *testing.T) {
	ctx := t.Context()
	org, otherOrg := uuid.NewString(), uuid.NewString()
	queries := store.New(testDB.Pool)
	project := func(org string) string {
		id := uuid.NewString()
		require.NoError(t, queries.CreateProject(ctx, &domain.Project{ID: id, OrgID: org, Name: id}))
		return id
	}
	quiet, loud, other := project(org), project(org), project(otherOrg)
	now := time.Now().UTC()
	today := time.Date(now.Year(), now.Month(), now.Day(), 0, 0, 0, 0, time.UTC)
	meter := func(projectID string, daysAgo int, meter string, amount int64) {
		_, err := testDB.Pool.Exec(ctx, `INSERT INTO usage_daily (project_id, day, meter, amount) VALUES ($1, $2::date, $3, $4)`,
			projectID, today.AddDate(0, 0, -daysAgo).Format("2006-01-02"), meter, amount)
		require.NoError(t, err)
	}
	for day := 1; day <= 7; day++ {
		meter(quiet, day, "compute_cost", 1_000_000)
		meter(loud, day, "compute_cost", 1_000_000)
		meter(other, day, "compute_cost", 1_000_000)
	}
	meter(quiet, 0, "compute_cost", 1_000_000)
	meter(loud, 0, "compute_cost", 11_000_000)
	meter(loud, 0, "token_cost", 900_000_000)
	meter(other, 0, "compute_cost", 1_000_000)

	service := insights.NewService(insights.NewPgStore(testDB.Pool))
	alerts, err := service.DetectAnomalies(ctx, org)
	require.NoError(t, err)
	assert.Equal(t, []insights.AnomalyAlert{{
		OrgID: org, Kind: insights.AnomalyKindSpend, TodaySpend: 12_000_000, Avg7dSpend: 2_000_000,
		SpikeRatio: 6, TopContributor: loud, Severity: insights.AnomalySeverityHigh,
	}}, alerts, "token cost is not part of spend")

	alerts, err = service.DetectAnomalies(ctx, otherOrg)
	require.NoError(t, err)
	assert.Empty(t, alerts)
}
