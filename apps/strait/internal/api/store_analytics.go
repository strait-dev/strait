package api

import (
	"context"
	"errors"
	"net/http"
	"time"

	"strait/internal/clickhouse"
	"strait/internal/store"
)

// The store of the analytics area.

// AnalyticsStore is every analytics query. ClickHouse answers them all
// (clickhouse.AnalyticsStore), and nothing answers in its place. It declares no
// method of its own.
//
//go:generate moq -stub -out mock_analyticsstore_test.go -pkg api . AnalyticsStore
type AnalyticsStore interface {
	CostRollupStore
	RunAnalytics
	JobAnalytics
	TagAnalytics
	PipelineAnalytics
	WebhookAnalytics
	EventAnalytics
	SpendAnalytics
}

// CostRollupStore is what the performance, cost and approval handlers need.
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

// PipelineAnalytics is what the pipeline analytics handlers need.
type PipelineAnalytics interface {
	GetPipelineStepDurations(ctx context.Context, projectID, pipelineID string, from, to time.Time) ([]store.StepDuration, error)
	GetPipelineCompletionRates(ctx context.Context, projectID string, from, to time.Time, bucket string) ([]store.PipelineCompletionBucket, error)
	GetPipelineSummary(ctx context.Context, projectID string, from, to time.Time) (*store.PipelineSummary, error)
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
	_ RunStatsStore = (*store.Queries)(nil)

	_ AnalyticsStore    = (*clickhouse.AnalyticsStore)(nil)
	_ CostRollupStore   = (*clickhouse.AnalyticsStore)(nil)
	_ RunAnalytics      = (*clickhouse.AnalyticsStore)(nil)
	_ JobAnalytics      = (*clickhouse.AnalyticsStore)(nil)
	_ TagAnalytics      = (*clickhouse.AnalyticsStore)(nil)
	_ PipelineAnalytics = (*clickhouse.AnalyticsStore)(nil)
	_ WebhookAnalytics  = (*clickhouse.AnalyticsStore)(nil)
	_ EventAnalytics    = (*clickhouse.AnalyticsStore)(nil)
	_ SpendAnalytics    = (*clickhouse.AnalyticsStore)(nil)
)

func (s *Server) statsStore() RunStatsStore { return s.store }

// requireAnalytics returns the analytics store, or the answer that this
// deployment has none.
func (s *Server) requireAnalytics() (AnalyticsStore, error) {
	if s.analyticsStore == nil {
		return nil, &typedAPIError{status: http.StatusServiceUnavailable, apiError: APIError{
			Code:    ErrorCodeAnalyticsNotConfigured,
			Message: "analytics need ClickHouse, which this deployment does not have; set CLICKHOUSE_ENABLED and CLICKHOUSE_URL",
		}}
	}
	return s.analyticsStore, nil
}

// analyticsAnswer reads why ClickHouse did not answer. It reports false for an
// error that says neither.
func analyticsAnswer(cause error) (errorAnswer, bool) {
	switch {
	case errors.Is(cause, clickhouse.ErrQueryTimeout):
		return errorAnswer{status: http.StatusGatewayTimeout, body: APIError{
			Code: ErrorCodeAnalyticsTimeout, Message: "the analytics query took too long; ask for a shorter time range or try again",
		}, cause: cause}, true
	case errors.Is(cause, clickhouse.ErrUnavailable):
		return errorAnswer{status: http.StatusServiceUnavailable, body: APIError{
			Code: ErrorCodeAnalyticsUnavailable, Message: "analytics are unavailable because ClickHouse does not answer; try again later",
		}, cause: cause}, true
	default:
		return errorAnswer{}, false
	}
}

// The narrow forms of requireAnalytics, for a handler that calls the backend
// itself. The range, bucket and top-n handlers name one method of their area
// instead.

func (s *Server) requireCostRollups() (CostRollupStore, error) { return s.requireAnalytics() }

func (s *Server) requirePipelineAnalytics() (PipelineAnalytics, error) { return s.requireAnalytics() }
