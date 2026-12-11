package api

import (
	"context"
	"time"

	"github.com/danielgtaylor/huma/v2"

	"strait/internal/store"
)

// The store of the analytics area.

// AnalyticsStore is every analytics query, backed by either Postgres
// (store.Queries) or ClickHouse (clickhouse.AnalyticsStore). It declares no method
// of its own.
//
//go:generate moq -stub -out mock_analyticsstore_test.go -pkg api . AnalyticsStore
type AnalyticsStore interface {
	CostRollupStore
	RunAnalytics
	JobAnalytics
	TagAnalytics
	WorkflowAnalytics
	WebhookAnalytics
	EventAnalytics
	SpendAnalytics
}

// CostRollupStore is the analytics both Postgres and ClickHouse answer and APIStore
// carries: performance, cost and approval rollups.
type CostRollupStore interface {
	GetPerformanceAnalyticsScoped(ctx context.Context, scope store.ProjectScope, periodHours int) (*store.PerformanceAnalytics, error)
	GetCostAnalyticsScoped(ctx context.Context, scope store.ProjectScope, from, to time.Time) (*store.CostAnalytics, error)
	GetCostTrendsScoped(ctx context.Context, scope store.ProjectScope, from, to time.Time) ([]store.CostTrendPoint, error)
	GetTopCostsScoped(ctx context.Context, scope store.ProjectScope, from, to time.Time, limit int) ([]store.TopCostItem, error)
	GetCostOutliersScoped(ctx context.Context, scope store.ProjectScope, from, to time.Time, threshold float64) ([]store.CostOutlier, error)
	GetApprovalStatsScoped(ctx context.Context, scope store.ProjectScope, from, to time.Time) (*store.ApprovalStats, error)
}

// RunStatsStore is what the queue stats and cost accounting need from Postgres.
type RunStatsStore interface {
	SumRunCostMicrousd(ctx context.Context, runID string) (int64, error)
	SumProjectDailyCostMicrousd(ctx context.Context, projectID string, timezone string) (int64, error)
	QueueStats(ctx context.Context) (*store.QueueStats, error)
	GetQueueStatsScoped(ctx context.Context, scope store.TenantScope) (*store.QueueStats, error)
	AggregateCostStatsHourly(ctx context.Context, hour time.Time) error
}

// RunAnalytics is what the run analytics handlers need.
type RunAnalytics interface {
	GetRunTimeline(ctx context.Context, projectID string, from, to time.Time, bucket string) ([]store.RunTimelineBucket, error)
	GetRunDurationDistribution(ctx context.Context, projectID string, from, to time.Time) ([]store.RunDurationBucket, error)
	GetRunFailureReasons(ctx context.Context, projectID string, from, to time.Time, limit int) ([]store.RunFailureReason, error)
	GetRunSummary(ctx context.Context, projectID string, from, to time.Time) (*store.RunSummary, error)
	GetRunsByTrigger(ctx context.Context, projectID string, from, to time.Time) ([]store.RunsByTrigger, error)
}

// JobAnalytics is what the job analytics handlers need.
type JobAnalytics interface {
	GetJobHistory(ctx context.Context, projectID, jobID string, from, to time.Time, bucket string) ([]store.JobHistoryBucket, error)
	GetJobComparison(ctx context.Context, projectID string, jobIDs []string, from, to time.Time) ([]store.JobComparison, error)
	GetJobReliability(ctx context.Context, projectID string, from, to time.Time, limit int) ([]store.JobReliability, error)
	GetRunsByVersion(ctx context.Context, projectID, jobID string, from, to time.Time) ([]store.RunsByVersion, error)
	GetJobCostRanking(ctx context.Context, projectID string, from, to time.Time, limit int) ([]store.JobCostRanking, error)
	GetTopFailingJobs(ctx context.Context, projectID string, from, to time.Time, limit int) ([]store.TopFailingJob, error)
}

// TagAnalytics is what the tag analytics handlers need.
type TagAnalytics interface {
	GetTagSummary(ctx context.Context, projectID string, from, to time.Time, limit int) ([]store.TagSummary, error)
	GetTopFailingTags(ctx context.Context, projectID string, from, to time.Time, limit int) ([]store.TopFailingTag, error)
	GetTagCost(ctx context.Context, projectID string, from, to time.Time, limit int) ([]store.TagCost, error)
}

// WorkflowAnalytics is what the workflow analytics handlers need.
type WorkflowAnalytics interface {
	GetWorkflowStepDurations(ctx context.Context, projectID, workflowID string, from, to time.Time) ([]store.StepDuration, error)
	GetWorkflowCompletionRates(ctx context.Context, projectID string, from, to time.Time, bucket string) ([]store.WorkflowCompletionBucket, error)
	GetWorkflowSummary(ctx context.Context, projectID string, from, to time.Time) (*store.WorkflowSummary, error)
}

// WebhookAnalytics is what the webhook analytics handlers need.
type WebhookAnalytics interface {
	GetWebhookDeliveryStats(ctx context.Context, projectID string, from, to time.Time) ([]store.WebhookEndpointStats, error)
	GetWebhookEndpointHealth(ctx context.Context, projectID string, from, to time.Time, bucket string) ([]store.WebhookHealthBucket, error)
	GetTopFailingWebhooks(ctx context.Context, projectID string, from, to time.Time, limit int) ([]store.TopFailingEndpoint, error)
}

// EventAnalytics is what the event analytics handlers need.
type EventAnalytics interface {
	GetEventVolume(ctx context.Context, projectID string, from, to time.Time, bucket string) ([]store.EventVolumeBucket, error)
	GetEventLatency(ctx context.Context, projectID string, from, to time.Time) (*store.EventLatencyStats, error)
}

// SpendAnalytics is what the cost forecast and cost by trigger handlers need.
type SpendAnalytics interface {
	GetCostForecast(ctx context.Context, projectID string, from, to time.Time) (*store.CostForecast, error)
	GetCostByTrigger(ctx context.Context, projectID string, from, to time.Time) ([]store.CostByTrigger, error)
}

var (
	_ AnalyticsStore    = (*store.Queries)(nil)
	_ CostRollupStore   = (*store.Queries)(nil)
	_ RunStatsStore     = (*store.Queries)(nil)
	_ RunAnalytics      = (*store.Queries)(nil)
	_ JobAnalytics      = (*store.Queries)(nil)
	_ TagAnalytics      = (*store.Queries)(nil)
	_ WorkflowAnalytics = (*store.Queries)(nil)
	_ WebhookAnalytics  = (*store.Queries)(nil)
	_ EventAnalytics    = (*store.Queries)(nil)
	_ SpendAnalytics    = (*store.Queries)(nil)
)

func (s *Server) statsStore() RunStatsStore { return s.store }

// analytics returns the ClickHouse analytics store when available, falling back to Postgres.
func (s *Server) analytics() AnalyticsStore {
	if s.analyticsStore != nil {
		return s.analyticsStore
	}
	if as, ok := s.store.(AnalyticsStore); ok {
		return as
	}
	return nil
}

// requireAnalytics returns the analytics store or an error suitable for huma
// handlers when no analytics backend is configured.
func (s *Server) requireAnalytics() (AnalyticsStore, error) {
	a := s.analytics()
	if a == nil {
		return nil, huma.Error503ServiceUnavailable("analytics store unavailable")
	}
	return a, nil
}

// The narrow forms of requireAnalytics, for a handler that calls the backend
// itself. The range, bucket and top-n handlers name one method of their area
// instead.

func (s *Server) requireCostRollups() (CostRollupStore, error) { return s.requireAnalytics() }

func (s *Server) requireWorkflowAnalytics() (WorkflowAnalytics, error) { return s.requireAnalytics() }
