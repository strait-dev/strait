package logdrain

import (
	"sync"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/metric"
)

type drainInstruments struct {
	inFlight metric.Int64UpDownCounter
	batches  metric.Int64Counter
	lag      metric.Float64Histogram
	expired  metric.Int64Counter
	behind   metric.Int64Gauge
	deadRuns metric.Int64Counter
	stopped  metric.Int64Counter
}

var drainMetrics = sync.OnceValue(func() drainInstruments {
	meter := otel.Meter("strait/logdrain")
	var m drainInstruments
	m.inFlight, _ = meter.Int64UpDownCounter("strait_log_drain_in_flight",
		metric.WithDescription("Drains this node is sending a batch for"))
	m.batches, _ = meter.Int64Counter("strait_log_drain_batches_total",
		metric.WithDescription("Log drain batches, by outcome"))
	m.lag, _ = meter.Float64Histogram("strait_log_drain_lag_seconds",
		metric.WithDescription("Age of the oldest run of a delivered batch since it was fed"),
		metric.WithUnit("s"))
	m.expired, _ = meter.Int64Counter("strait_log_drain_feed_expired_total",
		metric.WithDescription("Runs a log drain passed without sending because they were over 7 days old, once for each drain"))
	m.deadRuns, _ = meter.Int64Counter("strait_log_drain_runs_given_up_total",
		metric.WithDescription("Runs a log drain gave up on and passed without sending, by reason"))
	m.stopped, _ = meter.Int64Counter("strait_log_drain_stopped_total",
		metric.WithDescription("Log drains turned off because they failed for 7 days"))
	m.behind, _ = meter.Int64Gauge("strait_log_drain_behind",
		metric.WithDescription("Drains with fed runs they have not received, at the last sweep"))
	return m
})
