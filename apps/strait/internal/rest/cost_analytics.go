package rest

import (
	"context"
	"time"

	"github.com/danielgtaylor/huma/v2"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"

	"strait/internal/store"
)

type CostTimeRangeInput struct {
	From string `query:"from"`
	To   string `query:"to"`
}

type CostAnalyticsOutput struct {
	Body *store.CostAnalytics
}

func (s *Server) handleGetCostAnalytics(ctx context.Context, input *CostTimeRangeInput) (*CostAnalyticsOutput, error) {
	analytics, err := scopedCostRead(ctx, s, "GetCostAnalytics", "cost analytics", input.From, input.To,
		AnalyticsStore.GetCostAnalyticsScoped)
	if err != nil {
		return nil, err
	}
	return &CostAnalyticsOutput{Body: analytics}, nil
}

// scopedCostRead answers a cost endpoint over a time range for the caller's
// project scope, in a span named after it. what names the result in the error of
// a failed read.
func scopedCostRead[T any](
	ctx context.Context,
	s *Server,
	name, what, fromParam, toParam string,
	read func(a AnalyticsStore, ctx context.Context, scope store.ProjectScope, from, to time.Time) (T, error),
) (T, error) {
	var zero T
	ctx, span := otel.Tracer("strait").Start(ctx, "api."+name)
	defer span.End()

	projectID := projectIDFromContext(ctx)
	from, to, err := parseCostTimeRangeTyped(fromParam, toParam)
	if err != nil {
		return zero, err
	}
	span.SetAttributes(attribute.String(fieldFrom, from.Format(time.RFC3339)), attribute.String("to", to.Format(time.RFC3339)))

	scope, err := requestProjectScope(projectID)
	if err != nil {
		return zero, err
	}
	backend, err := s.requireAnalytics()
	if err != nil {
		return zero, err
	}
	result, err := read(backend, ctx, scope, from, to)
	if err != nil {
		return zero, internalError("failed to get "+what, err)
	}
	return result, nil
}

type CostTrendsInput struct {
	From string `query:"from"`
	To   string `query:"to"`
}
type CostTrendsOutput struct{ Body Page[store.CostTrendPoint] }

func (s *Server) handleGetCostTrends(ctx context.Context, input *CostTrendsInput) (*CostTrendsOutput, error) {
	trends, err := scopedCostRead(ctx, s, "GetCostTrends", "cost trends", input.From, input.To,
		AnalyticsStore.GetCostTrendsScoped)
	if err != nil {
		return nil, err
	}
	return &CostTrendsOutput{Body: wholeList(trends)}, nil
}

type TopCostsInput struct {
	From  string `query:"from"`
	To    string `query:"to"`
	Limit int    `query:"limit"`
}
type TopCostsOutput struct{ Body Page[store.TopCostItem] }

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
	span.SetAttributes(attribute.String(fieldFrom, from.Format(time.RFC3339)), attribute.String("to", to.Format(time.RFC3339)), attribute.Int("limit", limit))

	scope, err := requestProjectScope(projectID)
	if err != nil {
		return nil, err
	}
	backend, err := s.requireCostRollups()
	if err != nil {
		return nil, err
	}
	items, iErr := backend.GetTopCostsScoped(ctx, scope, from, to, limit)
	if iErr != nil {
		return nil, internalError("failed to get top costs", iErr)
	}
	return &TopCostsOutput{Body: wholeList(items)}, nil
}

const maxCostWindow = 90 * 24 * time.Hour
