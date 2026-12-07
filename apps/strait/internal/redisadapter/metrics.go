package redisadapter

import (
	"context"
	"sync"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

// Why a call got no answer.
const (
	reasonRejected = "rejected"
	reasonFailed   = "failed"
)

var (
	metricsOnce       sync.Once
	breakerState      metric.Int64Gauge
	breakerTransition metric.Int64Counter
	unavailable       metric.Int64Counter
)

func initMetrics() {
	metricsOnce.Do(func() {
		meter := otel.Meter("strait/redisadapter")
		breakerState, _ = meter.Int64Gauge("strait_redis_breaker_state",
			metric.WithDescription("Redis breaker state: 0 closed, 1 half open, 2 open"))
		breakerTransition, _ = meter.Int64Counter("strait_redis_breaker_transitions_total")
		unavailable, _ = meter.Int64Counter("strait_redis_unavailable_total",
			metric.WithDescription("Redis calls that got no answer, so the use's failure policy applied"))
	})
}

func recordBreakerState(c class, state string) {
	initMetrics()
	value := map[string]int64{StateClosed: 0, StateHalfOpen: 1, StateOpen: 2}[state]
	ctx := context.Background()
	breakerState.Record(ctx, value, metric.WithAttributes(attribute.String("class", c.String())))
	breakerTransition.Add(ctx, 1, metric.WithAttributes(
		attribute.String("class", c.String()),
		attribute.String("state", state),
	))
}

func recordUnavailable(ctx context.Context, use Use, reason string) {
	initMetrics()
	unavailable.Add(ctx, 1, metric.WithAttributes(
		attribute.String("use", use.name),
		attribute.String("policy", string(use.policy)),
		attribute.String("reason", reason),
	))
}
