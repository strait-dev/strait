package scheduler

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

const (
	bigValueSweepName     = "big_value_sweep"
	bigValueSweepInterval = time.Minute
	bigValueSweepBatch    = 200
	// bigValueSweepBatches bounds one pass, so that it ends well before a shutdown gives up on it. The
	// next pass takes up what is left.
	bigValueSweepBatches = 20
)

// BigValueBatch is what one batch of the sweep did. Failed values are tried again by a later pass.
type BigValueBatch struct {
	Due     int
	Deleted int
	Failed  int
}

// BigValueSweepConfig wires a BigValueSweep. Every field but Logger is required.
type BigValueSweepConfig struct {
	// Sweep deletes at most limit payloads and results that nothing refers to any more.
	Sweep func(ctx context.Context, limit int) (BigValueBatch, error)
	// Backlog reads how many of them wait, and for how long the oldest has.
	Backlog func(ctx context.Context) (due int64, oldest time.Duration, err error)
	Locker  AdvisoryLocker
	Logger  *slog.Logger
}

// BigValueSweep deletes large payloads and results from object storage after their last owner is gone.
type BigValueSweep struct {
	cfg BigValueSweepConfig
}

// NewBigValueSweep returns the sweep. Its Job runs it.
func NewBigValueSweep(cfg BigValueSweepConfig) *BigValueSweep {
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	return &BigValueSweep{cfg: cfg}
}

// Job is the sweep as a job of the scheduler.
func (s *BigValueSweep) Job() Job {
	return Job{Name: bigValueSweepName, Interval: bigValueSweepInterval, Long: true, Pass: s.RunOnce, Logger: s.cfg.Logger}
}

// RunOnce makes one pass on the process that holds the lock. Every process reports the backlog: a gauge
// keeps the last value its process wrote, and one that stopped leading would hold an alert open.
func (s *BigValueSweep) RunOnce(ctx context.Context) error {
	_, err := runWithOptionalAdvisoryLock(ctx, s.cfg.Locker, bigValueSweepLockID, s.pass)
	due, oldest, backlogErr := s.cfg.Backlog(ctx)
	if backlogErr != nil {
		return errors.Join(err, fmt.Errorf("read big value backlog: %w", backlogErr))
	}
	bigValueMetrics.due.Record(ctx, due)
	bigValueMetrics.oldest.Record(ctx, oldest.Seconds())
	return err
}

// pass takes batches until one is not full. A value whose object could not be deleted is leased for a
// while, so a failure does not stop the batches after it or make them find the same values.
func (s *BigValueSweep) pass(ctx context.Context) error {
	var failures error
	for range bigValueSweepBatches {
		batch, err := s.cfg.Sweep(ctx, bigValueSweepBatch)
		bigValueMetrics.swept.Add(ctx, int64(batch.Deleted), metric.WithAttributes(attribute.String("outcome", "deleted")))
		bigValueMetrics.swept.Add(ctx, int64(batch.Failed), metric.WithAttributes(attribute.String("outcome", "failed")))
		if err != nil {
			// One error is enough for the log: when storage is down every batch has the same one.
			failures = fmt.Errorf("sweep big values: %w", err)
		}
		if batch.Due < bigValueSweepBatch || ctx.Err() != nil || (err != nil && batch.Deleted == 0) {
			break
		}
	}
	return failures
}

type bigValueRuntimeMetrics struct {
	swept  metric.Int64Counter
	due    metric.Int64Gauge
	oldest metric.Float64Gauge
}

var bigValueMetrics = newBigValueMetrics()

func newBigValueMetrics() bigValueRuntimeMetrics {
	meter := otel.Meter("strait/scheduler")
	swept, _ := meter.Int64Counter(
		"strait_scheduler_big_values_swept_total",
		metric.WithDescription("Large payloads and results the sweep took, by outcome: deleted or failed"),
		metric.WithUnit("1"),
	)
	due, _ := meter.Int64Gauge(
		"strait_scheduler_big_values_due",
		metric.WithDescription("Large payloads and results that wait for the sweep"),
	)
	oldest, _ := meter.Float64Gauge(
		"strait_scheduler_big_values_oldest_due_seconds",
		metric.WithDescription("How long the oldest of them has waited"),
		metric.WithUnit("s"),
	)
	return bigValueRuntimeMetrics{swept: swept, due: due, oldest: oldest}
}
