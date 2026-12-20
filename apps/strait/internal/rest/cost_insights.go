package rest

import (
	"context"

	"github.com/danielgtaylor/huma/v2"

	"strait/internal/store"
)

type CostInsightsInput struct {
	From      string  `query:"from"`
	To        string  `query:"to"`
	Threshold float64 `query:"threshold"`
}

// costInsights are the runs that cost far more than the other runs of their job.
type costInsights struct {
	Outliers  []store.CostOutlier `json:"outliers"`
	Threshold float64             `json:"threshold" doc:"How many times the usual cost makes an outlier"`
}

type CostInsightsOutput struct {
	Body costInsights
}

func (s *Server) handleGetCostInsights(ctx context.Context, input *CostInsightsInput) (*CostInsightsOutput, error) {
	projectID := projectIDFromContext(ctx)

	from, to, err := parseCostTimeRangeTyped(input.From, input.To)
	if err != nil {
		return nil, err
	}

	threshold := input.Threshold
	if threshold == 0 {
		threshold = 2.0
	}
	if threshold <= 0 {
		return nil, huma.Error400BadRequest("threshold must be a positive number")
	}

	scope, err := requestProjectScope(projectID)
	if err != nil {
		return nil, err
	}
	backend, err := s.requireCostRollups()
	if err != nil {
		return nil, err
	}
	outliers, oErr := backend.GetCostOutliersScoped(ctx, scope, from, to, threshold)
	if oErr != nil {
		return nil, internalError("failed to get cost insights", oErr)
	}

	return &CostInsightsOutput{Body: costInsights{Outliers: outliers, Threshold: threshold}}, nil
}
