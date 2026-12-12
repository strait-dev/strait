package webhook

import (
	"context"
	"sync"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

type deliveryInstruments struct {
	inFlight           metric.Int64UpDownCounter
	claimSize          metric.Int64Histogram
	hostSaturated      metric.Int64Counter
	claimedByHostWalk  metric.Int64Counter
	outcomeBatchSize   metric.Int64Histogram
	breakerTransitions metric.Int64Counter
	breakerStoreErrors metric.Int64Counter
}

var (
	deliveryInstrumentsOnce sync.Once
	deliveryInstrumentSet   deliveryInstruments
)

func deliveryMetrics() *deliveryInstruments {
	deliveryInstrumentsOnce.Do(func() {
		meter := otel.Meter("strait/webhook")
		deliveryInstrumentSet.inFlight, _ = meter.Int64UpDownCounter("strait_webhook_deliveries_in_flight",
			metric.WithDescription("Delivery requests this node is sending"))
		deliveryInstrumentSet.claimSize, _ = meter.Int64Histogram("strait_webhook_claim_items",
			metric.WithDescription("Deliveries taken by one claim that found work"))
		deliveryInstrumentSet.hostSaturated, _ = meter.Int64Counter("strait_webhook_host_saturated_total",
			metric.WithDescription("Times an endpoint host reached this node's concurrency limit for one host"))
		deliveryInstrumentSet.claimedByHostWalk, _ = meter.Int64Counter("strait_webhook_claimed_by_host_walk_total",
			metric.WithDescription("Deliveries a claim found only by walking the hosts, behind older rows it could not take"))
		deliveryInstrumentSet.outcomeBatchSize, _ = meter.Int64Histogram("strait_webhook_outcome_batch_items",
			metric.WithDescription("Delivery outcomes written by one statement"))
		deliveryInstrumentSet.breakerTransitions, _ = meter.Int64Counter("strait_webhook_breaker_transitions_total",
			metric.WithDescription("Circuit breaker state changes on this node, by new state"))
		deliveryInstrumentSet.breakerStoreErrors, _ = meter.Int64Counter("strait_webhook_breaker_store_errors_total",
			metric.WithDescription("Failed calls to the shared circuit breaker state, by operation"))
	})
	return &deliveryInstrumentSet
}

func recordBreakerTransition(ctx context.Context, to string) {
	deliveryMetrics().breakerTransitions.Add(ctx, 1, metric.WithAttributes(attribute.String("to", to)))
}

func recordBreakerStoreError(ctx context.Context, operation string) {
	deliveryMetrics().breakerStoreErrors.Add(ctx, 1, metric.WithAttributes(attribute.String("operation", operation)))
}
