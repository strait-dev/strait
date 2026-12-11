package api

import (
	"context"
	"time"

	"strait/internal/store"

	"github.com/danielgtaylor/huma/v2"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
)

type CostTimeRangeInput struct {
	From string `query:"from"`
	To   string `query:"to"`
}

type CostAnalyticsOutput struct {
	Body *store.CostAnalytics
}

func (s *Server) handleGetCostAnalytics(ctx context.Context, input *CostTimeRangeInput) (*CostAnalyticsOutput, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "api.GetCostAnalytics")
	defer span.End()

	projectID := projectIDFromContext(ctx)
	from, to, err := parseCostTimeRangeTyped(input.From, input.To)
	if err != nil {
		return nil, err
	}

	span.SetAttributes(attribute.String("from", from.Format(time.RFC3339)), attribute.String("to", to.Format(time.RFC3339)))

	scope, err := requestProjectScope(projectID)
	if err != nil {
		return nil, err
	}
	backend, err := s.requireAnalytics()
	if err != nil {
		return nil, err
	}
	analytics, aErr := backend.GetCostAnalyticsScoped(ctx, scope, from, to)
	if aErr != nil {
		return nil, internalError("failed to get cost analytics", aErr)
	}
	return &CostAnalyticsOutput{Body: analytics}, nil
}

type CostTrendsInput struct {
	From string `query:"from"`
	To   string `query:"to"`
}
type CostTrendsOutput struct{ Body []store.CostTrendPoint }

func (s *Server) handleGetCostTrends(ctx context.Context, input *CostTrendsInput) (*CostTrendsOutput, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "api.GetCostTrends")
	defer span.End()

	projectID := projectIDFromContext(ctx)
	from, to, err := parseCostTimeRangeTyped(input.From, input.To)
	if err != nil {
		return nil, err
	}
	span.SetAttributes(attribute.String("from", from.Format(time.RFC3339)), attribute.String("to", to.Format(time.RFC3339)))

	scope, err := requestProjectScope(projectID)
	if err != nil {
		return nil, err
	}
	backend, err := s.requireAnalytics()
	if err != nil {
		return nil, err
	}
	trends, tErr := backend.GetCostTrendsScoped(ctx, scope, from, to)
	if tErr != nil {
		return nil, internalError("failed to get cost trends", tErr)
	}
	return &CostTrendsOutput{Body: trends}, nil
}

type TopCostsInput struct {
	From  string `query:"from"`
	To    string `query:"to"`
	Limit int    `query:"limit"`
}
type TopCostsOutput struct{ Body any }

func (s *Server) handleGetTopCosts(ctx context.Context, input *TopCostsInput) (*TopCostsOutput, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "api.GetTopCosts")
	defer span.End()

	projectID := projectIDFromContext(ctx)
	from, to, err := parseCostTimeRangeTyped(input.From, input.To)
	if err != nil {
		return nil, err
	}
	limit := input.Limit
	if limit == 0 {
		limit = 10
	}
	if limit < 1 || limit > 100 {
		return nil, huma.Error400BadRequest("limit must be between 1 and 100")
	}
	span.SetAttributes(attribute.String("from", from.Format(time.RFC3339)), attribute.String("to", to.Format(time.RFC3339)), attribute.Int("limit", limit))

	scope, err := requestProjectScope(projectID)
	if err != nil {
		return nil, err
	}
	backend, err := s.requireAnalytics()
	if err != nil {
		return nil, err
	}
	items, iErr := backend.GetTopCostsScoped(ctx, scope, from, to, limit)
	if iErr != nil {
		return nil, internalError("failed to get top costs", iErr)
	}
	return &TopCostsOutput{Body: items}, nil
}

const maxCostWindow = 90 * 24 * time.Hour
