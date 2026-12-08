package scheduler

import (
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/metric"
)

var cronMetrics = newCronMetrics()

// cronRuntimeMetrics are the signals of the schedule leader. The outcome of
// each fire is counted on telemetry.Metrics.CronTriggers.
type cronRuntimeMetrics struct {
	leader       metric.Int64Gauge
	batchSize    metric.Int64Histogram
	fallbacks    metric.Int64Counter
	deferred     metric.Int64Counter
	routeRetries metric.Int64Counter
}

func newCronMetrics() cronRuntimeMetrics {
	meter := otel.Meter("strait/scheduler")
	leader, _ := meter.Int64Gauge(
		"strait_cron_leader",
		metric.WithDescription("1 while this process fires schedules, 0 otherwise"),
		metric.WithUnit("1"),
	)
	batchSize, _ := meter.Int64Histogram(
		"strait_cron_batch_schedules",
		metric.WithDescription("Due schedules taken in one batch"),
		metric.WithUnit("1"),
		metric.WithExplicitBucketBoundaries(1, 5, 10, 25, 50, 100, 200),
	)
	fallbacks, _ := meter.Int64Counter(
		"strait_cron_batch_fallbacks_total",
		metric.WithDescription("Schedule batches that failed and were split into smaller ones"),
		metric.WithUnit("1"),
	)
	deferred, _ := meter.Int64Counter(
		"strait_cron_deferred_total",
		metric.WithDescription("Schedules put off because their fire could not be decided"),
		metric.WithUnit("1"),
	)
	routeRetries, _ := meter.Int64Counter(
		"strait_cron_route_retries_total",
		metric.WithDescription("Fire transactions run again after setting up a queue route"),
		metric.WithUnit("1"),
	)
	return cronRuntimeMetrics{
		leader: leader, batchSize: batchSize, fallbacks: fallbacks, deferred: deferred, routeRetries: routeRetries,
	}
}
