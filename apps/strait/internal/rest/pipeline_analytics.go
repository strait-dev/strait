package rest

import (
	"context"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"

	"strait/internal/store"
)

type PipelineStepDurationsInput struct {
	PipelineID string `query:"pipeline_id" required:"true" validate:"required"`
	From       string `query:"from"`
	To         string `query:"to"`
}
type PipelineStepDurationsOutput struct{ Body Page[store.StepDuration] }

func (s *Server) handlePipelineStepDurations(ctx context.Context, input *PipelineStepDurationsInput) (*PipelineStepDurationsOutput, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "api.PipelineStepDurations")
	defer span.End()
	projectID := projectIDFromContext(ctx)
	from, to, err := parseCostTimeRangeTyped(input.From, input.To)
	if err != nil {
		return nil, err
	}
	if _, err := s.ownedPipeline(ctx, input.PipelineID); err != nil {
		return nil, err
	}
	span.SetAttributes(attribute.String(fieldPipelineID, input.PipelineID), attribute.String(fieldFrom, from.Format(time.RFC3339)), attribute.String("to", to.Format(time.RFC3339)))
	backend, err := s.requirePipelineAnalytics()
	if err != nil {
		return nil, err
	}
	result, rErr := backend.GetPipelineStepDurations(ctx, projectID, input.PipelineID, from, to)
	if rErr != nil {
		return nil, internalError("failed to get pipeline step durations", rErr)
	}
	return &PipelineStepDurationsOutput{Body: wholeList(result)}, nil
}

type PipelineCompletionRatesInput struct {
	From   string `query:"from"`
	To     string `query:"to"`
	Bucket string `query:"bucket"`
}
type PipelineCompletionRatesOutput struct {
	Body Page[store.PipelineCompletionBucket]
}

func (s *Server) handlePipelineCompletionRates(ctx context.Context, input *PipelineCompletionRatesInput) (*PipelineCompletionRatesOutput, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "api.PipelineCompletionRates")
	defer span.End()
	projectID := projectIDFromContext(ctx)
	from, to, err := parseCostTimeRangeTyped(input.From, input.To)
	if err != nil {
		return nil, err
	}
	bucket, err := normalizeAnalyticsBucket(input.Bucket)
	if err != nil {
		return nil, err
	}
	span.SetAttributes(attribute.String(fieldFrom, from.Format(time.RFC3339)), attribute.String("to", to.Format(time.RFC3339)), attribute.String("bucket", bucket))
	backend, err := s.requirePipelineAnalytics()
	if err != nil {
		return nil, err
	}
	result, rErr := backend.GetPipelineCompletionRates(ctx, projectID, from, to, bucket)
	if rErr != nil {
		return nil, internalError("failed to get pipeline completion rates", rErr)
	}
	return &PipelineCompletionRatesOutput{Body: wholeList(result)}, nil
}

type PipelineAnalyticsSummaryInput struct {
	From string `query:"from"`
	To   string `query:"to"`
}
type PipelineAnalyticsSummaryOutput struct{ Body *store.PipelineSummary }

func (s *Server) handlePipelineAnalyticsSummary(ctx context.Context, input *PipelineAnalyticsSummaryInput) (*PipelineAnalyticsSummaryOutput, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "api.PipelineAnalyticsSummary")
	defer span.End()
	projectID := projectIDFromContext(ctx)
	from, to, err := parseCostTimeRangeTyped(input.From, input.To)
	if err != nil {
		return nil, err
	}
	span.SetAttributes(attribute.String(fieldFrom, from.Format(time.RFC3339)), attribute.String("to", to.Format(time.RFC3339)))
	backend, err := s.requirePipelineAnalytics()
	if err != nil {
		return nil, err
	}
	result, rErr := backend.GetPipelineSummary(ctx, projectID, from, to)
	if rErr != nil {
		return nil, internalError("failed to get pipeline summary", rErr)
	}
	return &PipelineAnalyticsSummaryOutput{Body: result}, nil
}
