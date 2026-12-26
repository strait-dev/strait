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

// Which lockout step ran on the process-local fallback.
const (
	authFallbackRecord = "record"
	authFallbackCheck  = "check"
)

var authFallbackOp = map[string]metric.AddOption{
	authFallbackRecord: metric.WithAttributeSet(attribute.NewSet(attribute.String("operation", authFallbackRecord))),
	authFallbackCheck:  metric.WithAttributeSet(attribute.NewSet(attribute.String("operation", authFallbackCheck))),
}

// What a merge of the process-local lockouts into Redis came to.
const (
	authMergeSent   = "sent"
	authMergeFailed = "failed"
)

var authMergeOutcome = map[string]metric.AddOption{
	authMergeSent:   metric.WithAttributeSet(attribute.NewSet(attribute.String("outcome", authMergeSent))),
	authMergeFailed: metric.WithAttributeSet(attribute.NewSet(attribute.String("outcome", authMergeFailed))),
}

// What a request that authenticated did about its failure counter.
const (
	authResetSent    = "sent"
	authResetSkipped = "skipped"
)

var authResetOutcome = map[string]metric.AddOption{
	authResetSent:    metric.WithAttributeSet(attribute.NewSet(attribute.String("outcome", authResetSent))),
	authResetSkipped: metric.WithAttributeSet(attribute.NewSet(attribute.String("outcome", authResetSkipped))),
}

var (
	metricsOnce   sync.Once
	authResets    metric.Int64Counter
	authFallbacks metric.Int64Counter
	authMerges    metric.Int64Counter
	leaseCalls    metric.Int64Counter
	leaseSlices   metric.Int64Histogram
)

func initMetrics() {
	metricsOnce.Do(func() {
		meter := otel.Meter("strait/ratelimit")
		leaseCalls, _ = meter.Int64Counter("strait_ratelimit_leases_total",
			metric.WithDescription("Calls to Redis for a slice of a rate limit window, or to confirm one"))
		authFallbacks, _ = meter.Int64Counter("strait_auth_lockout_fallback_total",
			metric.WithDescription("Lockout steps answered from process-local state because Redis could not be reached"))
		authMerges, _ = meter.Int64Counter("strait_auth_lockout_merge_total",
			metric.WithDescription("Merges of the process-local lockouts into Redis after an outage"))
		authResets, _ = meter.Int64Counter("strait_auth_lockout_reset_total",
			metric.WithDescription("Successful authentications that cleared a failure counter (sent) or found none to clear (skipped)"))
		leaseSlices, _ = meter.Int64Histogram("strait_ratelimit_lease_items",
			metric.WithDescription("Requests granted by one slice"),
			metric.WithExplicitBucketBoundaries(1, 2, 5, 10, 25, 50, 100, 250, 500, 1000))
	})
}

func recordLease(ctx context.Context, outcome string, granted int) {
	initMetrics()
	leaseCalls.Add(ctx, 1, leaseOutcome[outcome]) //nolint:nilaway // OTel returns a usable instrument alongside any error
	if granted > 0 {
		leaseSlices.Record(ctx, int64(granted)) //nolint:nilaway // OTel returns a usable instrument alongside any error
	}
}

func recordAuthLockoutFallback(ctx context.Context, operation string) {
	initMetrics()
	authFallbacks.Add(ctx, 1, authFallbackOp[operation]) //nolint:nilaway // OTel returns a usable instrument alongside any error
}

func recordAuthLockoutMerge(ctx context.Context, outcome string) {
	initMetrics()
	authMerges.Add(ctx, 1, authMergeOutcome[outcome]) //nolint:nilaway // OTel returns a usable instrument alongside any error
}

func recordAuthLockoutReset(ctx context.Context, outcome string) {
	initMetrics()
	authResets.Add(ctx, 1, authResetOutcome[outcome]) //nolint:nilaway // OTel returns a usable instrument alongside any error
}
