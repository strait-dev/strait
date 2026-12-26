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
	reasonBusy     = "busy"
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
		breakerTransition, _ = meter.Int64Counter("strait_redis_breaker_transitions_total",
			metric.WithDescription("State changes of the Redis circuit breaker"))
		unavailable, _ = meter.Int64Counter("strait_redis_unavailable_total",
			metric.WithDescription("Redis calls that got no answer, so the use's failure policy applied"))
	})
}

func recordBreakerState(c class, state string) {
	initMetrics()
	value := map[string]int64{StateClosed: 0, StateHalfOpen: 1, StateOpen: 2}[state]
	ctx := context.Background()
	breakerState.Record(ctx, value, metric.WithAttributes(attribute.String("class", c.String()))) //nolint:nilaway // OTel returns a usable instrument alongside any error
	breakerTransition.Add(ctx, 1, metric.WithAttributes(                                          //nolint:nilaway // OTel returns a usable instrument alongside any error
		attribute.String("class", c.String()),
		attribute.String("state", state),
	))
}

type unansweredLabels struct {
	rejected metric.AddOption
	failed   metric.AddOption
	busy     metric.AddOption
}

func labelled(use Use) Use {
	label := func(reason string) metric.AddOption {
		return metric.WithAttributeSet(attribute.NewSet(
			attribute.String("use", use.name),
			attribute.String("policy", string(use.policy)),
			attribute.String("reason", reason),
		))
	}
	use.labels = &unansweredLabels{rejected: label(reasonRejected), failed: label(reasonFailed), busy: label(reasonBusy)}
	return use
}

func recordUnavailable(ctx context.Context, use Use, reason string) {
	initMetrics()
	label := use.labels.failed
	switch reason {
	case reasonRejected:
		label = use.labels.rejected
	case reasonBusy:
		label = use.labels.busy
	}
	unavailable.Add(ctx, 1, label) //nolint:nilaway // OTel returns a usable instrument alongside any error
}
