package pubsub

import (
	"context"
	"sync"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

var (
	metricsOnce  sync.Once
	dropped      metric.Int64Counter
	resubscribes metric.Int64Counter
	connected    metric.Int64Gauge
)

func initMetrics() {
	metricsOnce.Do(func() {
		meter := otel.Meter("strait/pubsub")
		dropped, _ = meter.Int64Counter("strait_pubsub_ring_dropped_total",
			metric.WithDescription("Messages dropped because a subscriber was not reading"))
		resubscribes, _ = meter.Int64Counter("strait_pubsub_resubscribes_total",
			metric.WithDescription("Attempts to replace a lost Redis subscription"))
		connected, _ = meter.Int64Gauge("strait_pubsub_subscription_up",
			metric.WithDescription("1 while Redis has confirmed the node's subscription"))
	})
}

// The labels are built once: a flood drops a message per message routed. Each
// group also has its option slice built once, because passing a measurement
// option through the variadic interface allocates on every call.
var (
	controlLabel = metric.WithAttributeSet(attribute.NewSet(attribute.String("group", "control")))
	dataLabel    = metric.WithAttributeSet(attribute.NewSet(attribute.String("group", "data")))
	channelLabel = metric.WithAttributeSet(attribute.NewSet(attribute.String("group", "channel")))
	controlOpts  = []metric.AddOption{controlLabel}
	dataOpts     = []metric.AddOption{dataLabel}
	channelOpts  = []metric.AddOption{channelLabel}
)

// groupOptions keeps the label set small: a connection for one channel is
// named after that channel.
func groupOptions(group string) []metric.AddOption {
	switch group {
	case "control":
		return controlOpts
	case "data":
		return dataOpts
	}
	return channelOpts
}

func groupRecordOptions(group string) []metric.RecordOption {
	switch group {
	case "control":
		return controlRecordOpts
	case "data":
		return dataRecordOpts
	}
	return channelRecordOpts
}

var (
	controlRecordOpts = []metric.RecordOption{controlLabel}
	dataRecordOpts    = []metric.RecordOption{dataLabel}
	channelRecordOpts = []metric.RecordOption{channelLabel}
)

func recordDropped(ctx context.Context, group string, n int) {
	initMetrics()
	dropped.Add(ctx, int64(n), groupOptions(group)...) //nolint:nilaway // OTel returns a usable instrument alongside any error
}

func recordResubscribe(ctx context.Context, group string) {
	initMetrics()
	resubscribes.Add(ctx, 1, groupOptions(group)...) //nolint:nilaway // OTel returns a usable instrument alongside any error
}

func recordConnected(ctx context.Context, group string, up bool) {
	initMetrics()
	var value int64
	if up {
		value = 1
	}
	connected.Record(ctx, value, groupRecordOptions(group)...) //nolint:nilaway // OTel returns a usable instrument alongside any error
}
