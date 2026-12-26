package rest

import (
	"context"
	"time"

	"strait/internal/store"
)

func (mock *AnalyticsStoreMock) GetPerformanceAnalyticsScoped(ctx context.Context, scope store.ProjectScope, periodHours int) (*store.PerformanceAnalytics, error) {
	return mock.GetPerformanceAnalytics(ctx, scope.ProjectID(), periodHours)
}

func (mock *AnalyticsStoreMock) GetCostAnalyticsScoped(ctx context.Context, scope store.ProjectScope, from, to time.Time) (*store.CostAnalytics, error) {
	return mock.GetCostAnalytics(ctx, scope.ProjectID(), from, to)
}

func (mock *AnalyticsStoreMock) GetCostTrendsScoped(ctx context.Context, scope store.ProjectScope, from, to time.Time) ([]store.CostTrendPoint, error) {
	return mock.GetCostTrends(ctx, scope.ProjectID(), from, to)
}

func (mock *AnalyticsStoreMock) GetTopCostsScoped(ctx context.Context, scope store.ProjectScope, from, to time.Time, limit int) ([]store.TopCostItem, error) {
	return mock.GetTopCosts(ctx, scope.ProjectID(), from, to, limit)
}

func (mock *AnalyticsStoreMock) GetCostOutliersScoped(ctx context.Context, scope store.ProjectScope, from, to time.Time, threshold float64) ([]store.CostOutlier, error) {
	return mock.GetCostOutliers(ctx, scope.ProjectID(), from, to, threshold)
}

func (mock *AnalyticsStoreMock) GetApprovalStatsScoped(ctx context.Context, scope store.ProjectScope, from, to time.Time) (*store.ApprovalStats, error) {
	return mock.GetApprovalStats(ctx, scope.ProjectID(), from, to)
}
