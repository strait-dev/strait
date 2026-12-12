package scheduler

import (
	"context"
	"log/slog"
	"regexp"
	"sync/atomic"
	"time"

	"strait/internal/store"
)

const partitionReclaimerAdvisoryLockID int64 = 0x5374507274526563 // "StPrtRec"

var partitionMonthRe = regexp.MustCompile(`^enqueue_outbox_history_p(\d{4})_(\d{2})$`)

type PartitionReclaimer struct {
	store          PartitionReclaimerStore
	advisoryLocker AdvisoryLocker
	interval       time.Duration
	safetyMonths   int
	logger         *slog.Logger
	iterations     atomic.Int64
	dropped        atomic.Int64
	errors         atomic.Int64
}

type PartitionReclaimerStore interface {
	ListOutboxHistoryPartitions(ctx context.Context) ([]string, error)
	PartitionEstimatedRowCount(ctx context.Context, partition string) (int64, error)
	DropPartitionIfEmptyWithTimeout(ctx context.Context, partition string, timeout time.Duration) (bool, error)
	DatabaseTime(ctx context.Context) (time.Time, error)
}

type PartitionReclaimerConfig struct {
	Interval     time.Duration
	SafetyMonths int
	Logger       *slog.Logger
}

const (
	defaultPartitionReclaimInterval = 24 * time.Hour
	partitionDropLockTimeout        = 5 * time.Second
)

func NewPartitionReclaimer(s PartitionReclaimerStore, cfg PartitionReclaimerConfig) *PartitionReclaimer {
	p := &PartitionReclaimer{
		store:        s,
		interval:     cfg.Interval,
		safetyMonths: cfg.SafetyMonths,
		logger:       cfg.Logger,
	}
	if p.interval <= 0 {
		p.interval = defaultPartitionReclaimInterval
	}
	if p.safetyMonths < 1 {
		p.safetyMonths = 2
	}
	if p.logger == nil {
		p.logger = slog.Default()
	}
	return p
}

func (p *PartitionReclaimer) WithAdvisoryLocker(locker AdvisoryLocker) *PartitionReclaimer {
	p.advisoryLocker = locker
	return p
}

func (p *PartitionReclaimer) Iterations() int64 { return p.iterations.Load() }
func (p *PartitionReclaimer) Dropped() int64    { return p.dropped.Load() }
func (p *PartitionReclaimer) Errors() int64     { return p.errors.Load() }

// Job drops the partitions that hold nothing any more.
func (p *PartitionReclaimer) Job() Job {
	return Job{Name: "partition_reclaimer", Long: true, Interval: p.interval, AtStart: true, Pass: p.runOnce, Logger: p.logger}
}

func (p *PartitionReclaimer) RunOnceForTest(ctx context.Context) error {
	return p.runOnce(ctx)
}

func (p *PartitionReclaimer) runOnce(ctx context.Context) error {
	defer func() {
		p.iterations.Add(1)
		if r := recover(); r != nil {
			p.logger.Warn("partition reclaimer panic recovered", "panic", r)
			p.errors.Add(1)
		}
	}()

	acquired, err := runWithOptionalAdvisoryLock(ctx, p.advisoryLocker, partitionReclaimerAdvisoryLockID, p.runLocked)
	if err != nil {
		return err
	}
	if !acquired {
		return nil
	}
	return nil
}

func (p *PartitionReclaimer) runLocked(ctx context.Context) error {
	outboxPartitions, err := p.store.ListOutboxHistoryPartitions(ctx)
	if err != nil {
		p.logger.Warn("partition reclaimer: list outbox history partitions failed", "error", err)
		p.errors.Add(1)
		return err
	}
	// Which month is old enough is decided on the database clock.
	now, err := p.store.DatabaseTime(ctx)
	if err != nil {
		p.logger.Warn("partition reclaimer: read database time failed", "error", err)
		p.errors.Add(1)
		return err
	}
	p.reclaimPartitions(ctx, outboxPartitions, now)

	return nil
}

func (p *PartitionReclaimer) reclaimPartitions(ctx context.Context, partitions []string, now time.Time) {
	cutoff := now.UTC().AddDate(0, -p.safetyMonths, 0)
	cutoffMonth := time.Date(cutoff.Year(), cutoff.Month(), 1, 0, 0, 0, 0, time.UTC)

	for _, name := range partitions {
		m := partitionMonthRe.FindStringSubmatch(name)
		if m == nil {
			continue
		}
		partMonth, err := time.Parse("2006_01", m[1]+"_"+m[2])
		if err != nil {
			continue
		}
		if !partMonth.Before(cutoffMonth) {
			continue
		}

		est, err := p.store.PartitionEstimatedRowCount(ctx, name)
		if err == nil && est > 0 {
			p.logger.Debug("partition reclaimer: skipping non-empty partition (estimate)", "partition", name, "estimated_rows", est)
			continue
		}

		dropped, err := p.store.DropPartitionIfEmptyWithTimeout(ctx, name, partitionDropLockTimeout)
		if err != nil {
			p.logger.Warn("partition reclaimer: drop failed", "partition", name, "error", err)
			p.errors.Add(1)
			continue
		}
		if !dropped {
			p.logger.Debug("partition reclaimer: skipping non-empty partition", "partition", name)
			continue
		}
		p.dropped.Add(1)
		p.logger.Info("partition reclaimer: dropped empty partition", "partition", name)
	}
}

var _ PartitionReclaimerStore = (*store.Queries)(nil)
