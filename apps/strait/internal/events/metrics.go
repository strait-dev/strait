package events

import (
	"context"
	"sync"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"strait/internal/store"
)

type outboxInstruments struct {
	published  metric.Int64Counter
	counted    metric.Int64Counter
	sinkErrors metric.Int64Counter
	oldestAge  metric.Float64Gauge
	unexported metric.Float64Gauge
	owed       metric.Float64Gauge
	pending    metric.Int64Gauge
	failed     metric.Int64Gauge
	timeline   metric.Int64Counter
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
		instruments.counted, _ = meter.Int64Counter("strait_events_job_stats_runs_total",
			metric.WithDescription("Finished runs the relay added to the job health rollup"))
		instruments.sinkErrors, _ = meter.Int64Counter("strait_events_outbox_sink_errors_total",
			metric.WithDescription("Failed deliveries to a sink, by sink"))
		instruments.oldestAge, _ = meter.Float64Gauge("strait_events_outbox_oldest_unpublished_seconds",
			metric.WithDescription("Age of the oldest event still to be published"))
		instruments.unexported, _ = meter.Float64Gauge("strait_events_outbox_oldest_unexported_seconds",
			metric.WithDescription("Age of the oldest published event still to be exported to ClickHouse"))
		instruments.owed, _ = meter.Float64Gauge("strait_events_outbox_sink_oldest_owed_seconds",
			metric.WithDescription("How long a sink has been owed its oldest event, by sink, 0 when it is owed none"))
		instruments.pending, _ = meter.Int64Gauge("strait_events_outbox_pending",
			metric.WithDescription("Events still to be published"))
		instruments.failed, _ = meter.Int64Gauge("strait_events_outbox_failed",
			metric.WithDescription("Events the relay gave up on"))
		instruments.timeline, _ = meter.Int64Counter("strait_events_outbox_timeline_rows_total",
			metric.WithDescription("Run timeline rows the analytics export copied"))
	})
	return &instruments
}

func recordSinkError(ctx context.Context, sink string) {
	outboxMetrics().sinkErrors.Add(ctx, 1, metric.WithAttributes(attribute.String("sink", sink)))
}

// recordTimelineRows counts the rows of one page of the timeline export.
func recordTimelineRows(ctx context.Context, rows int) {
	outboxMetrics().timeline.Add(ctx, int64(rows))
}

func recordBacklog(ctx context.Context, backlog store.OutboxBacklog) {
	m := outboxMetrics()
	m.oldestAge.Record(ctx, backlog.OldestAge.Seconds())
	m.unexported.Record(ctx, backlog.OldestUnexportedAge.Seconds())
	m.pending.Record(ctx, backlog.Pending)
	m.failed.Record(ctx, backlog.Failed)
}

// recordOwed reports every sink, so that one that has caught up reads 0.
func recordOwed(ctx context.Context, sink string, age time.Duration) {
	outboxMetrics().owed.Record(ctx, age.Seconds(), metric.WithAttributes(attribute.String("sink", sink)))
}
