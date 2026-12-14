package scheduler

import (
	"context"
	"log/slog"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"strait/internal/store"
)

// init reports the singletons of this process. A process reports only the locks it
// asks for, so one in api or gateway mode reports none.
func init() {
	observeSingletons(otel.Meter("strait/scheduler"), store.LeaderLockSight)
}

// observeSingletons reports, for each singleton the process asked to lead, how long
// ago it last saw a holder, how long that may last, and how often the process became
// the holder. The fleet has no holder for the smallest gap of its processes, which
// is too long when it passes the bound by more than a lock session's lease.
func observeSingletons(meter metric.Meter, sight func(lockID int64) (store.LeaderSight, bool)) {
	gap, _ := meter.Float64ObservableGauge(
		"strait_scheduler_singleton_gap_seconds",
		metric.WithDescription("Time since this process last saw a holder of the singleton's lock, itself or another process"),
		metric.WithUnit("s"),
	)
	bound, _ := meter.Float64ObservableGauge(
		"strait_scheduler_singleton_bound_seconds",
		metric.WithDescription("Longest time the singleton goes without a holder when its holder's process dies"),
		metric.WithUnit("s"),
	)
	changes, _ := meter.Int64ObservableCounter(
		"strait_scheduler_singleton_holder_changes_total",
		metric.WithDescription("Times this process took the singleton's lock and was not its last known holder"),
		metric.WithUnit("1"),
	)
	singletons := Singletons()
	_, err := meter.RegisterCallback(func(_ context.Context, observer metric.Observer) error {
		for _, s := range singletons {
			seen, asked := sight(s.LockID)
			if !asked {
				continue
			}
			attrs := metric.WithAttributes(attribute.String("singleton", s.Name))
			observer.ObserveFloat64(gap, max(time.Since(seen.HeldAt).Seconds(), 0), attrs)
			observer.ObserveFloat64(bound, s.Bound.Seconds(), attrs)
			observer.ObserveInt64(changes, seen.Taken, attrs)
		}
		return nil
	}, gap, bound, changes)
	if err != nil {
		slog.Warn("singleton metrics are not reported", "error", err)
	}
}
