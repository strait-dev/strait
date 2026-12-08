package ratelimit

import (
	"context"
	"sync"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

// What a lease call came back with.
const (
	leaseGranted   = "granted"
	leaseConfirmed = "confirmed"
	leaseExhausted = "exhausted"
	leaseFailed    = "failed"
)

// The attribute sets are built once: a lease is on the request path.
var leaseOutcome = map[string]metric.AddOption{
	leaseGranted:   metric.WithAttributeSet(attribute.NewSet(attribute.String("outcome", leaseGranted))),
	leaseConfirmed: metric.WithAttributeSet(attribute.NewSet(attribute.String("outcome", leaseConfirmed))),
	leaseExhausted: metric.WithAttributeSet(attribute.NewSet(attribute.String("outcome", leaseExhausted))),
	leaseFailed:    metric.WithAttributeSet(attribute.NewSet(attribute.String("outcome", leaseFailed))),
}

var (
	metricsOnce sync.Once
	leaseCalls  metric.Int64Counter
	leaseSlices metric.Int64Histogram
)

func initMetrics() {
	metricsOnce.Do(func() {
		meter := otel.Meter("strait/ratelimit")
		leaseCalls, _ = meter.Int64Counter("strait_ratelimit_leases_total",
			metric.WithDescription("Calls to Redis for a slice of a rate limit window, or to confirm one"))
		leaseSlices, _ = meter.Int64Histogram("strait_ratelimit_lease_items",
			metric.WithDescription("Requests granted by one slice"),
			metric.WithExplicitBucketBoundaries(1, 2, 5, 10, 25, 50, 100, 250, 500, 1000))
	})
}

func recordLease(ctx context.Context, outcome string, granted int) {
	initMetrics()
	leaseCalls.Add(ctx, 1, leaseOutcome[outcome])
	if granted > 0 {
		leaseSlices.Record(ctx, int64(granted))
	}
}
