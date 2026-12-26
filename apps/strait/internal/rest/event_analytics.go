package rest

import (
	"context"

	"strait/internal/store"
)

type EventVolumeInput struct {
	From   string `query:"from"`
	To     string `query:"to"`
	Bucket string `query:"bucket"`
}
type EventVolumeOutput struct{ Body Page[store.EventVolumeBucket] }

func (s *Server) handleEventVolume(ctx context.Context, input *EventVolumeInput) (*EventVolumeOutput, error) {
	result, err := rangeAnalytics(ctx, s, "EventVolume", "event volume", input.From, input.To,
		byBucket(input.Bucket, AnalyticsStore.GetEventVolume))
	if err != nil {
		return nil, err
	}
	return &EventVolumeOutput{Body: wholeList(result)}, nil
}

type EventLatencyInput struct {
	From string `query:"from"`
	To   string `query:"to"`
}
type EventLatencyOutput struct{ Body *store.EventLatencyStats }

func (s *Server) handleEventLatency(ctx context.Context, input *EventLatencyInput) (*EventLatencyOutput, error) {
	result, err := rangeAnalytics(ctx, s, "EventLatency", "event latency", input.From, input.To,
		overRange(AnalyticsStore.GetEventLatency))
	if err != nil {
		return nil, err
	}
	return &EventLatencyOutput{Body: result}, nil
}

type CostForecastInput struct {
	From string `query:"from"`
	To   string `query:"to"`
}
type CostForecastOutput struct{ Body *store.CostForecast }

func (s *Server) handleCostForecast(ctx context.Context, input *CostForecastInput) (*CostForecastOutput, error) {
	result, err := rangeAnalytics(ctx, s, "CostForecast", "cost forecast", input.From, input.To,
		overRange(AnalyticsStore.GetCostForecast))
	if err != nil {
		return nil, err
	}
	return &CostForecastOutput{Body: result}, nil
}

type CostByTriggerInput struct {
	From string `query:"from"`
	To   string `query:"to"`
}
type CostByTriggerOutput struct{ Body Page[store.CostByTrigger] }

func (s *Server) handleCostByTrigger(ctx context.Context, input *CostByTriggerInput) (*CostByTriggerOutput, error) {
	result, err := rangeAnalytics(ctx, s, "CostByTrigger", "cost by trigger", input.From, input.To,
		overRange(AnalyticsStore.GetCostByTrigger))
	if err != nil {
		return nil, err
	}
	return &CostByTriggerOutput{Body: wholeList(result)}, nil
}
