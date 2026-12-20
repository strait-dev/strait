package rest

import (
	"context"
	"sync"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

const (
	resyncReconnect = "reconnect"
	resyncOverflow  = "overflow"
)

var (
	activityMetricsOnce sync.Once
	activityResyncs     metric.Int64Counter
	activityFlushFrames metric.Int64Histogram

	resyncReconnectLabel = metric.WithAttributeSet(attribute.NewSet(attribute.String(fieldReason, resyncReconnect)))
	resyncOverflowLabel  = metric.WithAttributeSet(attribute.NewSet(attribute.String(fieldReason, resyncOverflow)))
)

func initActivityStreamMetrics() {
	activityMetricsOnce.Do(func() {
		meter := otel.Meter("strait/api")
		activityResyncs, _ = meter.Int64Counter("strait_sse_activity_resyncs_total",
			metric.WithDescription("Activity streams told to end because updates were lost: the node reconnected to Redis, or the stream did not read in time"))
		activityFlushFrames, _ = meter.Int64Histogram("strait_sse_activity_flush_items",
			metric.WithDescription("Updates written to an activity stream by one flush"),
			metric.WithExplicitBucketBoundaries(1, 2, 4, 8, 16, 32, 64))
	})
}

func recordActivityStreamResync(ctx context.Context, reason string) {
	initActivityStreamMetrics()
	label := resyncReconnectLabel
	if reason == resyncOverflow {
		label = resyncOverflowLabel
	}
	activityResyncs.Add(ctx, 1, label) //nolint:nilaway // OTel returns a usable instrument alongside any error
}

func recordActivityStreamFlush(ctx context.Context, frames int) {
	initActivityStreamMetrics()
	activityFlushFrames.Record(ctx, int64(frames)) //nolint:nilaway // OTel returns a usable instrument alongside any error
}
