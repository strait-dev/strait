package scheduler

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"strait/internal/store"
)

// indexMaintainerAdvisoryLockID is the pg_advisory_lock key used to ensure
// only one worker instance runs REINDEX per cycle when multiple workers
// share a database. Equals "StraitIx" packed into an int64.
const indexMaintainerAdvisoryLockID int64 = 0x5374726169744978

// defaultReindexTargets are the partial indexes that accumulate bloat fastest
// because they churn on queue state transitions. They benefit most from
// periodic REINDEX CONCURRENTLY.
var defaultReindexTargets = []string{
	"idx_runs_live",
	"idx_webhook_deliveries_pending",
	"idx_runs_wake_due",
	"idx_runs_definition_created",
}

type IndexMaintenanceStore interface {
	ReindexIndexConcurrently(ctx context.Context, indexName string) error
}

type IndexMaintainer struct {
	store          IndexMaintenanceStore
	interval       time.Duration
	indexes        []string
	logger         *slog.Logger
	advisoryLocker AdvisoryLocker
}

func NewIndexMaintainer(store IndexMaintenanceStore, interval time.Duration) *IndexMaintainer {
	if interval <= 0 {
		interval = defaultIndexMaintenanceInterval()
	}

	return &IndexMaintainer{
		store:    store,
		interval: interval,
		indexes:  append([]string(nil), defaultReindexTargets...),
		logger:   slog.Default(),
	}
}

func defaultIndexMaintenanceInterval() time.Duration {
	return 24 * time.Hour
}

// WithAdvisoryLocker enables single-leader execution across multiple worker
// instances sharing the same database. When set, each cycle acquires a
// PostgreSQL advisory lock and skips the cycle if another instance holds it.
// Matches the reaper's single-leader pattern.
func (m *IndexMaintainer) WithAdvisoryLocker(locker AdvisoryLocker) *IndexMaintainer {
	m.advisoryLocker = locker
	return m
}

// Job rebuilds the partial indexes that bloat.
func (m *IndexMaintainer) Job() Job {
	return Job{
		Name: "index_maintainer", Loop: "index-maintenance", Interval: m.interval, Logger: m.logger,
		LockID: indexMaintainerAdvisoryLockID, Locker: m.advisoryLocker, Pass: m.runLocked,
	}
}

func (m *IndexMaintainer) runLocked(ctx context.Context) error {
	for _, indexName := range m.indexes {
		if err := m.store.ReindexIndexConcurrently(ctx, indexName); err != nil {
			if errors.Is(err, store.ErrIndexNotFound) {
				m.logger.Debug("skipping missing reindex target", "index", indexName)
				continue
			}
			m.logger.Error("failed to reindex partial index", "index", indexName, "error", err)
			continue
		}
		m.logger.Info("reindexed partial index", "index", indexName)
	}
	return nil
}
