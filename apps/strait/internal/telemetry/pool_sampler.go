package telemetry

import (
	"context"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

// PoolSampler reports a database connection pool: the connections acquired, idle,
// open and allowed, and how many callers waited for one and for how long. Every
// scrape reads the pool itself, so no value is older than the scrape.
type PoolSampler struct {
	stat     func() poolStat
	meter    metric.Meter
	logger   *slog.Logger
	acquired metric.Int64ObservableGauge
	idle     metric.Int64ObservableGauge
	total    metric.Int64ObservableGauge
	maxConns metric.Int64ObservableGauge
	waits    metric.Int64ObservableCounter
	waited   metric.Float64ObservableCounter
	// attributes names the pool on every instrument once Named is called.
	attributes metric.MeasurementOption
}

// poolStat is what one scrape reads from a pool.
type poolStat struct {
	acquired, idle, total, maxConns int32
	waits                           int64
	waited                          time.Duration
}

// NewPoolSampler creates the instruments of a pool. They report nothing until Run.
// The interval has no effect: the pool is read when it is scraped.
func NewPoolSampler(pool *pgxpool.Pool, _ time.Duration, logger *slog.Logger) (*PoolSampler, error) {
	if logger == nil {
		logger = slog.Default()
	}
	meter := otel.Meter("strait/db_pool")

	acquired, err := meter.Int64ObservableGauge("strait_db_pool_acquired_conns",
		metric.WithDescription("Connections currently acquired from the pool"))
	if err != nil {
		return nil, err
	}
	idle, err := meter.Int64ObservableGauge("strait_db_pool_idle_conns",
		metric.WithDescription("Connections currently idle in the pool"))
	if err != nil {
		return nil, err
	}
	total, err := meter.Int64ObservableGauge("strait_db_pool_total_conns",
		metric.WithDescription("Total connections in the pool (acquired, idle and being opened)"))
	if err != nil {
		return nil, err
	}
	maxConns, err := meter.Int64ObservableGauge("strait_db_pool_max_conns",
		metric.WithDescription("Maximum pool size"))
	if err != nil {
		return nil, err
	}

	waits, err := meter.Int64ObservableCounter("strait_db_pool_acquire_waits_total",
		metric.WithDescription("Acquires that found no idle connection, the opening of one included"),
		metric.WithUnit("1"))
	if err != nil {
		return nil, err
	}
	waited, err := meter.Float64ObservableCounter("strait_db_pool_acquire_wait_seconds_total",
		metric.WithDescription("Time those acquires waited for their connection"),
		metric.WithUnit("s"))
	if err != nil {
		return nil, err
	}

	return &PoolSampler{
		stat: func() poolStat { return readPool(pool) }, meter: meter, logger: logger,
		acquired: acquired, idle: idle, total: total, maxConns: maxConns,
		waits: waits, waited: waited, attributes: metric.WithAttributes(),
	}, nil
}

func readPool(pool *pgxpool.Pool) poolStat {
	stat := pool.Stat()
	return poolStat{
		acquired: stat.AcquiredConns(), idle: stat.IdleConns(), total: stat.TotalConns(), maxConns: stat.MaxConns(),
		waits: stat.EmptyAcquireCount(), waited: stat.EmptyAcquireWaitTime(),
	}
}

// Named labels the sampler's instruments with the pool it reads. Call it before Run.
func (s *PoolSampler) Named(pool string) {
	s.attributes = metric.WithAttributes(attribute.String("pool", pool))
}

// Run reports the pool on every scrape until ctx is cancelled.
func (s *PoolSampler) Run(ctx context.Context) {
	registration, err := s.meter.RegisterCallback(s.observe,
		s.acquired, s.idle, s.total, s.maxConns, s.waits, s.waited)
	if err != nil {
		s.logger.Warn("database pool is not measured", "error", err)
		return
	}
	<-ctx.Done()
	if err := registration.Unregister(); err != nil {
		s.logger.Warn("failed to stop measuring the database pool", "error", err)
	}
}

// observe reports the pool as it is now. A value below zero would break the rate of a
// counter and the share of a gauge, so it is reported as zero.
func (s *PoolSampler) observe(_ context.Context, o metric.Observer) error {
	stat := s.stat()
	o.ObserveInt64(s.acquired, int64(max(stat.acquired, 0)), s.attributes)
	o.ObserveInt64(s.idle, int64(max(stat.idle, 0)), s.attributes)
	o.ObserveInt64(s.total, int64(max(stat.total, 0)), s.attributes)
	o.ObserveInt64(s.maxConns, int64(max(stat.maxConns, 0)), s.attributes)
	o.ObserveInt64(s.waits, max(stat.waits, 0), s.attributes)
	o.ObserveFloat64(s.waited, max(stat.waited, 0).Seconds(), s.attributes)
	return nil
}
