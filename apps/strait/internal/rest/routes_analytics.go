package rest

import (
	"net/http"

	"strait/internal/domain"
)

func (s *Server) registerAnalytics(t *Table) {
	t.Section(Section{Plane: PlaneCustomer, Prefix: "/v2/analytics", NeedsProject: true, Guards: []Guard{{"requireProjectWideAnalytics", s.requireProjectWideAnalytics}, {"readFromAnalyticsPool", s.readFromAnalyticsPool}}, Permission: Needs(domain.PermissionStatsRead)})

	Add(t, Op[StatsInput, StatsOutput]{
		ID: "get-stats", Method: http.MethodGet, Path: "/v2/stats",
		Summary: "Get project statistics", Tag: "Stats",
		Description: "Returns aggregate statistics for the current project including job and run counts.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionStatsRead),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeAuthenticationRequired, CodeNotFound, CodeInternalError},
		Handle: s.handleStats,
	})

	Add(t, Op[PerformanceAnalyticsInput, PerformanceAnalyticsOutput]{
		ID: "get-performance-analytics", Method: http.MethodGet, Path: "/v2/analytics/performance",
		Summary: "Get performance analytics", Tag: tagAnalytics,
		Description: "Returns job execution performance metrics including p50/p95/p99 latencies.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionStatsRead),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeInternalError, CodeServiceUnavailable, CodeGatewayTimeout},
		Handle: s.handleGetPerformanceAnalytics,
	})

	Add(t, Op[CostTimeRangeInput, CostAnalyticsOutput]{
		ID: "get-cost-analytics", Method: http.MethodGet, Path: "/v2/analytics/costs",
		Summary: "Get cost analytics", Tag: tagAnalytics,
		Description: "Returns cost analytics for the current month.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionStatsRead),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeInternalError, CodeServiceUnavailable, CodeGatewayTimeout},
		Handle: s.handleGetCostAnalytics,
	})

	Add(t, Op[CostTrendsInput, CostTrendsOutput]{
		ID: "get-cost-trends", Method: http.MethodGet, Path: "/v2/analytics/cost-trends",
		Summary: "Get cost trends", Tag: tagAnalytics,
		Description: "Returns cost trend data over time for identifying spending patterns.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionStatsRead),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeInternalError, CodeServiceUnavailable, CodeGatewayTimeout},
		Handle: s.handleGetCostTrends,
	})

	Add(t, Op[TopCostsInput, TopCostsOutput]{
		ID: "get-top-costs", Method: http.MethodGet, Path: "/v2/analytics/top-costs",
		Summary: "Get top cost contributors", Tag: tagAnalytics,
		Description: "Returns the jobs contributing most to overall costs.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionStatsRead),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeInternalError, CodeServiceUnavailable, CodeGatewayTimeout},
		Handle: s.handleGetTopCosts,
	})

	Add(t, Op[ApprovalStatsInput, ApprovalStatsOutput]{
		ID: "get-approval-stats", Method: http.MethodGet, Path: "/v2/analytics/approvals",
		Summary: "Get approval statistics", Tag: tagAnalytics,
		Description: "Returns statistics about pipeline approval steps including wait times.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionStatsRead),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeInternalError, CodeServiceUnavailable, CodeGatewayTimeout},
		Handle: s.handleGetApprovalStats,
	})

	Add(t, Op[CostInsightsInput, CostInsightsOutput]{
		ID: "get-cost-insights", Method: http.MethodGet, Path: "/v2/analytics/cost-insights",
		Summary: "Get cost insights", Tag: tagAnalytics,
		Description: "Returns actionable insights for reducing costs based on usage patterns.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionStatsRead),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeInternalError, CodeServiceUnavailable, CodeGatewayTimeout},
		Handle: s.handleGetCostInsights,
	})

	Add(t, Op[RunTimelineInput, RunTimelineOutput]{
		ID: "get-runs-over-time", Method: http.MethodGet, Path: "/v2/analytics/runs-over-time",
		Summary: "Get run timeline", Tag: tagAnalytics,
		Description: "Returns time-series data of run executions bucketed by interval.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionStatsRead),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeInternalError, CodeServiceUnavailable, CodeGatewayTimeout},
		Handle: s.handleRunTimeline,
	})

	Add(t, Op[RunDurationDistributionInput, RunDurationDistributionOutput]{
		ID: "get-run-duration-distribution", Method: http.MethodGet, Path: "/v2/analytics/run-duration-distribution",
		Summary: "Get run duration distribution", Tag: tagAnalytics,
		Description: "Returns a histogram of run durations across percentile buckets.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionStatsRead),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeInternalError, CodeServiceUnavailable, CodeGatewayTimeout},
		Handle: s.handleRunDurationDistribution,
	})

	Add(t, Op[RunFailureReasonsInput, RunFailureReasonsOutput]{
		ID: "get-run-failure-reasons", Method: http.MethodGet, Path: "/v2/analytics/run-failure-reasons",
		Summary: "Get run failure reasons", Tag: tagAnalytics,
		Description: "Returns the most common failure reasons across runs.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionStatsRead),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeInternalError, CodeServiceUnavailable, CodeGatewayTimeout},
		Handle: s.handleRunFailureReasons,
	})

	Add(t, Op[RunSummaryInput, RunSummaryOutput]{
		ID: "get-run-summary", Method: http.MethodGet, Path: "/v2/analytics/run-summary",
		Summary: "Get run summary", Tag: tagAnalytics,
		Description: "Returns aggregate summary statistics for runs in the specified period.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionStatsRead),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeInternalError, CodeServiceUnavailable, CodeGatewayTimeout},
		Handle: s.handleRunSummary,
	})

	Add(t, Op[RunsByTriggerInput, RunsByTriggerOutput]{
		ID: "get-runs-by-trigger", Method: http.MethodGet, Path: "/v2/analytics/runs-by-trigger",
		Summary: "Get runs by trigger type", Tag: tagAnalytics,
		Description: "Returns run counts grouped by trigger type (cron, API, event, webhook).",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionStatsRead),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeInternalError, CodeServiceUnavailable, CodeGatewayTimeout},
		Handle: s.handleRunsByTrigger,
	})

	Add(t, Op[JobComparisonInput, JobComparisonOutput]{
		ID: "get-job-comparison", Method: http.MethodGet, Path: "/v2/analytics/job-comparison",
		Summary: "Get job comparison", Tag: tagAnalytics,
		Description: "Returns side-by-side performance comparison across jobs.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionStatsRead),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeInternalError, CodeServiceUnavailable, CodeGatewayTimeout},
		Handle: s.handleJobComparison,
	})

	Add(t, Op[JobReliabilityInput, JobReliabilityOutput]{
		ID: "get-job-reliability", Method: http.MethodGet, Path: "/v2/analytics/job-reliability",
		Summary: "Get job reliability", Tag: tagAnalytics,
		Description: "Returns reliability metrics (success rate, MTTR, MTBF) for jobs.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionStatsRead),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeInternalError, CodeServiceUnavailable, CodeGatewayTimeout},
		Handle: s.handleJobReliability,
	})

	Add(t, Op[RunsByVersionInput, RunsByVersionOutput]{
		ID: "get-runs-by-version", Method: http.MethodGet, Path: "/v2/analytics/runs-by-version",
		Summary: "Get runs by job version", Tag: tagAnalytics,
		Description: "Returns run metrics grouped by job version to track version performance.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionStatsRead),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeInternalError, CodeServiceUnavailable, CodeGatewayTimeout},
		Handle: s.handleRunsByVersion,
	})

	Add(t, Op[TopFailingJobsInput, TopFailingJobsOutput]{
		ID: "get-top-failing-jobs", Method: http.MethodGet, Path: "/v2/analytics/top-failing-jobs",
		Summary: "Get top failing jobs", Tag: tagAnalytics,
		Description: "Returns jobs with the highest failure rates in the specified period.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionStatsRead),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeInternalError, CodeServiceUnavailable, CodeGatewayTimeout},
		Handle: s.handleTopFailingJobs,
	})

	Add(t, Op[JobHistoryInput, JobHistoryOutput]{
		ID: "get-job-history", Method: http.MethodGet, Path: "/v2/analytics/job-history",
		Summary: "Get job execution history", Tag: tagAnalytics,
		Description: "Returns historical execution data for a specific job.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionStatsRead),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeInternalError, CodeServiceUnavailable, CodeGatewayTimeout},
		Handle: s.handleJobHistory,
	})

	Add(t, Op[TagSummaryInput, TagSummaryOutput]{
		ID: "get-tag-summary", Method: http.MethodGet, Path: "/v2/analytics/tag-summary",
		Summary: "Get tag summary", Tag: tagAnalytics,
		Description: "Returns aggregate metrics grouped by tag for resource categorization.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionStatsRead),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeInternalError, CodeServiceUnavailable, CodeGatewayTimeout},
		Handle: s.handleTagSummary,
	})

	Add(t, Op[TopFailingTagsInput, TopFailingTagsOutput]{
		ID: "get-top-failing-tags", Method: http.MethodGet, Path: "/v2/analytics/top-failing-tags",
		Summary: "Get top failing tags", Tag: tagAnalytics,
		Description: "Returns tags associated with the highest failure rates.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionStatsRead),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeInternalError, CodeServiceUnavailable, CodeGatewayTimeout},
		Handle: s.handleTopFailingTags,
	})

	Add(t, Op[TagCostInput, TagCostOutput]{
		ID: "get-cost-by-tag", Method: http.MethodGet, Path: "/v2/analytics/cost-by-tag",
		Summary: "Get tag cost breakdown", Tag: tagAnalytics,
		Description: "Returns cost data grouped by tag for cost allocation.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionStatsRead),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeInternalError, CodeServiceUnavailable, CodeGatewayTimeout},
		Handle: s.handleTagCost,
	})

	Add(t, Op[PipelineCompletionRatesInput, PipelineCompletionRatesOutput]{
		ID: "get-pipeline-completion-rates", Method: http.MethodGet, Path: "/v2/analytics/pipeline-completion-rates",
		Summary: "Get pipeline completion rates", Tag: tagAnalytics,
		Description: "Returns completion and success rates for pipelines.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionStatsRead),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeInternalError, CodeServiceUnavailable, CodeGatewayTimeout},
		Handle: s.handlePipelineCompletionRates,
	})

	Add(t, Op[PipelineAnalyticsSummaryInput, PipelineAnalyticsSummaryOutput]{
		ID: "get-pipeline-analytics-summary", Method: http.MethodGet, Path: "/v2/analytics/pipeline-summary",
		Summary: "Get pipeline analytics summary", Tag: tagAnalytics,
		Description: "Returns aggregate analytics across all pipelines.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionStatsRead),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeInternalError, CodeServiceUnavailable, CodeGatewayTimeout},
		Handle: s.handlePipelineAnalyticsSummary,
	})

	Add(t, Op[PipelineStepDurationsInput, PipelineStepDurationsOutput]{
		ID: "get-pipeline-step-durations", Method: http.MethodGet, Path: "/v2/analytics/pipeline-step-durations",
		Summary: "Get pipeline step durations", Tag: tagAnalytics,
		Description: "Returns average and percentile duration metrics for each step in a pipeline.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionStatsRead),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeInternalError, CodeServiceUnavailable, CodeGatewayTimeout},
		Handle: s.handlePipelineStepDurations,
	})

	Add(t, Op[WebhookDeliveryStatsInput, WebhookDeliveryStatsOutput]{
		ID: "get-webhook-delivery-stats", Method: http.MethodGet, Path: "/v2/analytics/webhook-deliveries",
		Summary: "Get webhook delivery statistics", Tag: tagAnalytics,
		Description: "Returns delivery success rates and latency metrics for webhooks.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionStatsRead),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeInternalError, CodeServiceUnavailable, CodeGatewayTimeout},
		Handle: s.handleWebhookDeliveryStats,
	})

	Add(t, Op[WebhookEndpointHealthInput, WebhookEndpointHealthOutput]{
		ID: "get-webhook-endpoint-health", Method: http.MethodGet, Path: "/v2/analytics/webhook-endpoint-health",
		Summary: "Get webhook endpoint health", Tag: tagAnalytics,
		Description: "Returns health metrics for webhook endpoints including error rates.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionStatsRead),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeInternalError, CodeServiceUnavailable, CodeGatewayTimeout},
		Handle: s.handleWebhookEndpointHealth,
	})

	Add(t, Op[TopFailingWebhooksInput, TopFailingWebhooksOutput]{
		ID: "get-top-failing-webhooks", Method: http.MethodGet, Path: "/v2/analytics/top-failing-webhooks",
		Summary: "Get top failing webhooks", Tag: tagAnalytics,
		Description: "Returns webhook endpoints with the highest failure rates.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionStatsRead),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeInternalError, CodeServiceUnavailable, CodeGatewayTimeout},
		Handle: s.handleTopFailingWebhooks,
	})

	Add(t, Op[EventVolumeInput, EventVolumeOutput]{
		ID: "get-event-volume", Method: http.MethodGet, Path: "/v2/analytics/event-volume",
		Summary: "Get event volume", Tag: tagAnalytics,
		Description: "Returns event volume time-series data.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionStatsRead),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeInternalError, CodeServiceUnavailable, CodeGatewayTimeout},
		Handle: s.handleEventVolume,
	})

	Add(t, Op[EventLatencyInput, EventLatencyOutput]{
		ID: "get-event-latency", Method: http.MethodGet, Path: "/v2/analytics/event-latency",
		Summary: "Get event latency", Tag: tagAnalytics,
		Description: "Returns latency metrics for event processing.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionStatsRead),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeInternalError, CodeServiceUnavailable, CodeGatewayTimeout},
		Handle: s.handleEventLatency,
	})

	Add(t, Op[CostForecastInput, CostForecastOutput]{
		ID: "get-cost-forecast", Method: http.MethodGet, Path: "/v2/analytics/cost-forecast",
		Summary: "Get cost forecast", Tag: tagAnalytics,
		Description: "Returns projected costs based on historical usage trends.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionStatsRead),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeInternalError, CodeServiceUnavailable, CodeGatewayTimeout},
		Handle: s.handleCostForecast,
	})

	Add(t, Op[CostByTriggerInput, CostByTriggerOutput]{
		ID: "get-cost-by-trigger", Method: http.MethodGet, Path: "/v2/analytics/cost-by-trigger",
		Summary: "Get cost by trigger type", Tag: tagAnalytics,
		Description: "Returns cost breakdown grouped by trigger type.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionStatsRead),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeInternalError, CodeServiceUnavailable, CodeGatewayTimeout},
		Handle: s.handleCostByTrigger,
	})
}
