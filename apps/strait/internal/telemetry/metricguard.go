package telemetry

import (
	"context"
	"math"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

// Reasons recorded on the rejected-values counter.
const (
	MetricRejectNotFinite = "not_finite"
	MetricRejectNegative  = "negative"
)

// guardedMeter wraps a meter so that counters and histograms drop values that
// would corrupt a series: NaN and infinities on any of them, negative values
// on counters. Each drop adds one to strait_metric_values_rejected_total, so a
// bad call site shows up in one place instead of silently skewing a rate.
type guardedMeter struct {
	metric.Meter

	rejected metric.Int64Counter
}

// newGuardedMeter returns inner with value guards on its counters and
// histograms. When the rejected counter cannot be created the guards still
// drop bad values.
func newGuardedMeter(inner metric.Meter) metric.Meter {
	rejected, _ := inner.Int64Counter(
		"strait_metric_values_rejected_total",
		metric.WithDescription("Metric values dropped before recording, by reason"),
	)
	return &guardedMeter{Meter: inner, rejected: rejected}
}

func (g *guardedMeter) Int64Counter(name string, opts ...metric.Int64CounterOption) (metric.Int64Counter, error) {
	c, err := g.Meter.Int64Counter(name, opts...)
	if err != nil {
		return c, err
	}
	return guardedInt64Counter{Int64Counter: c, g: g}, nil
}

func (g *guardedMeter) Float64Counter(name string, opts ...metric.Float64CounterOption) (metric.Float64Counter, error) {
	c, err := g.Meter.Float64Counter(name, opts...)
	if err != nil {
		return c, err
	}
	return guardedFloat64Counter{Float64Counter: c, g: g}, nil
}

func (g *guardedMeter) Float64Histogram(name string, opts ...metric.Float64HistogramOption) (metric.Float64Histogram, error) {
	h, err := g.Meter.Float64Histogram(name, opts...)
	if err != nil {
		return h, err
	}
	return guardedFloat64Histogram{Float64Histogram: h, g: g}, nil
}

func (g *guardedMeter) reject(ctx context.Context, reason string) {
	if g.rejected == nil {
		return
	}
	g.rejected.Add(ctx, 1, metric.WithAttributes(attribute.String("reason", reason)))
}

type guardedInt64Counter struct {
	metric.Int64Counter

	g *guardedMeter
}

func (c guardedInt64Counter) Add(ctx context.Context, incr int64, opts ...metric.AddOption) {
	if incr < 0 {
		c.g.reject(ctx, MetricRejectNegative)
		return
	}
	c.Int64Counter.Add(ctx, incr, opts...)
}

type guardedFloat64Counter struct {
	metric.Float64Counter

	g *guardedMeter
}

func (c guardedFloat64Counter) Add(ctx context.Context, incr float64, opts ...metric.AddOption) {
	switch {
	case math.IsNaN(incr) || math.IsInf(incr, 0):
		c.g.reject(ctx, MetricRejectNotFinite)
	case incr < 0:
		c.g.reject(ctx, MetricRejectNegative)
	default:
		c.Float64Counter.Add(ctx, incr, opts...)
	}
}

type guardedFloat64Histogram struct {
	metric.Float64Histogram

	g *guardedMeter
}

func (h guardedFloat64Histogram) Record(ctx context.Context, value float64, opts ...metric.RecordOption) {
	if math.IsNaN(value) || math.IsInf(value, 0) {
		h.g.reject(ctx, MetricRejectNotFinite)
		return
	}
	h.Float64Histogram.Record(ctx, value, opts...)
}
