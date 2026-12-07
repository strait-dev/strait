package events

import (
	"context"
	"sync"

	"strait/internal/store"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

type outboxInstruments struct {
	published  metric.Int64Counter
	sinkErrors metric.Int64Counter
	oldestAge  metric.Float64Gauge
	pending    metric.Int64Gauge
	failed     metric.Int64Gauge
}

var (
	instrumentsOnce sync.Once
	instruments     outboxInstruments
)

func outboxMetrics() *outboxInstruments {
	instrumentsOnce.Do(func() {
		meter := otel.Meter("strait/events")
		instruments.published, _ = meter.Int64Counter("strait_events_outbox_published_total",
			metric.WithDescription("Events the relay published"))
		instruments.sinkErrors, _ = meter.Int64Counter("strait_events_outbox_sink_errors_total",
			metric.WithDescription("Failed deliveries to a sink, by sink"))
		instruments.oldestAge, _ = meter.Float64Gauge("strait_events_outbox_oldest_unpublished_seconds",
			metric.WithDescription("Age of the oldest event still to be published"))
		instruments.pending, _ = meter.Int64Gauge("strait_events_outbox_pending",
			metric.WithDescription("Events still to be published"))
		instruments.failed, _ = meter.Int64Gauge("strait_events_outbox_failed",
			metric.WithDescription("Events the relay gave up on"))
	})
	return &instruments
}

func recordSinkError(ctx context.Context, sink string) {
	outboxMetrics().sinkErrors.Add(ctx, 1, metric.WithAttributes(attribute.String("sink", sink)))
}

func recordBacklog(ctx context.Context, backlog store.OutboxBacklog) {
	m := outboxMetrics()
	m.oldestAge.Record(ctx, backlog.OldestAge.Seconds())
	m.pending.Record(ctx, backlog.Pending)
	m.failed.Record(ctx, backlog.Failed)
}
