package api

import (
	"context"
)

type RunTimelineInput struct {
	From   string `query:"from"`
	To     string `query:"to"`
	Bucket string `query:"bucket"`
}
type RunTimelineOutput struct{ Body any }

func (s *Server) handleRunTimeline(ctx context.Context, input *RunTimelineInput) (*RunTimelineOutput, error) {
	result, err := rangeAnalytics(ctx, s, "RunTimeline", "run timeline", input.From, input.To,
		byBucket(input.Bucket, AnalyticsStore.GetRunTimeline))
	if err != nil {
		return nil, err
	}
	return &RunTimelineOutput{Body: result}, nil
}

type RunDurationDistributionInput struct {
	From string `query:"from"`
	To   string `query:"to"`
}
type RunDurationDistributionOutput struct{ Body any }

func (s *Server) handleRunDurationDistribution(ctx context.Context, input *RunDurationDistributionInput) (*RunDurationDistributionOutput, error) {
	result, err := rangeAnalytics(ctx, s, "RunDurationDistribution", "duration distribution", input.From, input.To,
		overRange(AnalyticsStore.GetRunDurationDistribution))
	if err != nil {
		return nil, err
	}
	return &RunDurationDistributionOutput{Body: result}, nil
}

type RunFailureReasonsInput struct {
	From  string `query:"from"`
	To    string `query:"to"`
	Limit int    `query:"limit"`
}
type RunFailureReasonsOutput struct{ Body any }

func (s *Server) handleRunFailureReasons(ctx context.Context, input *RunFailureReasonsInput) (*RunFailureReasonsOutput, error) {
	result, err := rangeAnalytics(ctx, s, "RunFailureReasons", "failure reasons", input.From, input.To,
		topN(zeroIsRefused(input.Limit, 10, 100), AnalyticsStore.GetRunFailureReasons))
	if err != nil {
		return nil, err
	}
	return &RunFailureReasonsOutput{Body: result}, nil
}

type RunSummaryInput struct {
	From string `query:"from"`
	To   string `query:"to"`
}
type RunSummaryOutput struct{ Body any }

func (s *Server) handleRunSummary(ctx context.Context, input *RunSummaryInput) (*RunSummaryOutput, error) {
	result, err := rangeAnalytics(ctx, s, "RunSummary", "run summary", input.From, input.To,
		overRange(AnalyticsStore.GetRunSummary))
	if err != nil {
		return nil, err
	}
	return &RunSummaryOutput{Body: result}, nil
}

type RunsByTriggerInput struct {
	From string `query:"from"`
	To   string `query:"to"`
}
type RunsByTriggerOutput struct{ Body any }

func (s *Server) handleRunsByTrigger(ctx context.Context, input *RunsByTriggerInput) (*RunsByTriggerOutput, error) {
	result, err := rangeAnalytics(ctx, s, "RunsByTrigger", "runs by trigger", input.From, input.To,
		overRange(AnalyticsStore.GetRunsByTrigger))
	if err != nil {
		return nil, err
	}
	return &RunsByTriggerOutput{Body: result}, nil
}
