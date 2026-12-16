package scheduler

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync/atomic"
	"time"

	"strait/internal/store"
)

// Daily partition ensurer.
//
// The enqueue outbox history is partitioned by month. This loop creates the
// current month and the months ahead, so a long-lived service never reaches a
// month with no partition.
//
// The journal of workflow runs (workflow_run_steps) is partitioned by the UTC
// day of its run ids. The loop creates the coming days too: a step of a run
// whose day has no partition lands in the default partition and stays there
// until its run is deleted. A day ends empty once every run of it is deleted,
// which deletes their steps, and an empty day long past is dropped so the days
// do not pile up.

// PartitionEnsurer runs periodically to keep outbox history partitions current.
type PartitionEnsurer struct {
	store          PartitionEnsurerStore
	advisoryLocker AdvisoryLocker
	interval       time.Duration
	monthsAhead    int
	journal        WorkflowJournalPartitions
	logger         *slog.Logger
	iterations     atomic.Int64
	errors         atomic.Int64
}

// PartitionEnsurerStore is the minimal store surface the ensurer needs.
// Satisfied by *store.Queries.
type PartitionEnsurerStore interface {
	EnsureOutboxHistoryPartitions(ctx context.Context, monthsAhead int) error
}

// WorkflowJournalPartitions creates and drops the day partitions of the
// workflow journal. Satisfied by *store.Queries.
type WorkflowJournalPartitions interface {
	EnsureWorkflowJournalPartitions(ctx context.Context, system store.SystemScope, from time.Time, days int) error
	DropEmptyWorkflowJournalPartitions(ctx context.Context, system store.SystemScope, endedBefore time.Time) (int, error)
}

const (
	// journalDaysAhead is how many days after today have a journal partition.
	// The loop runs once a day and may miss some, so a week is kept, as the
	// migration made it.
	journalDaysAhead = 7
	// journalDayKept is how long after its day an empty journal partition
	// stays. It is tidiness, not safety: a later save of a run of a dropped day
	// goes to the default partition.
	journalDayKept = 45 * 24 * time.Hour
)

var journalPartitionScope = store.NewSystemScope("workflow_journal_partitions")

// PartitionEnsurerConfig configures the ensurer.
type PartitionEnsurerConfig struct {
	Interval    time.Duration
	MonthsAhead int
	Logger      *slog.Logger
}

const defaultPartitionEnsureInterval = 24 * time.Hour

// NewPartitionEnsurer builds the ensurer with defaults.
func NewPartitionEnsurer(s PartitionEnsurerStore, cfg PartitionEnsurerConfig) *PartitionEnsurer {
	p := &PartitionEnsurer{
		store:       s,
		interval:    cfg.Interval,
		monthsAhead: cfg.MonthsAhead,
		logger:      cfg.Logger,
	}
	if p.interval <= 0 {
		p.interval = defaultPartitionEnsureInterval
	}
	if p.monthsAhead < 1 {
		p.monthsAhead = 2
	}
	if p.logger == nil {
		p.logger = slog.Default()
	}
	return p
}

// WithAdvisoryLocker enables single-leader ensurer across replicas.
func (p *PartitionEnsurer) WithAdvisoryLocker(locker AdvisoryLocker) *PartitionEnsurer {
	p.advisoryLocker = locker
	return p
}

// WithWorkflowJournal makes the ensurer keep the day partitions of the
// workflow journal too.
func (p *PartitionEnsurer) WithWorkflowJournal(journal WorkflowJournalPartitions) *PartitionEnsurer {
	p.journal = journal
	return p
}

// Iterations returns the number of completed ensurer cycles. For tests.
func (p *PartitionEnsurer) Iterations() int64 { return p.iterations.Load() }

// Errors returns the cumulative number of failed ensurer cycles.
func (p *PartitionEnsurer) Errors() int64 { return p.errors.Load() }

// Run blocks until ctx is cancelled.
// Job creates the partitions the coming months need.
func (p *PartitionEnsurer) Job() Job {
	return Job{Name: "partition_ensurer", Long: true, Interval: p.interval, AtStart: true, Pass: p.runOnce, Logger: p.logger}
}

// RunOnceForTest is an exported shim for integration tests.
func (p *PartitionEnsurer) RunOnceForTest(ctx context.Context) error {
	return p.runOnce(ctx)
}

func (p *PartitionEnsurer) runOnce(ctx context.Context) (err error) {
	defer func() {
		p.iterations.Add(1)
		if r := recover(); r != nil {
			p.logger.Warn("partition ensurer panic recovered", "panic", r)
			p.errors.Add(1)
			err = fmt.Errorf("partition ensurer panic: %v", r)
		}
	}()

	acquired, err := runWithOptionalAdvisoryLock(ctx, p.advisoryLocker, partitionEnsurerAdvisoryLockID, p.runLocked)
	if err != nil {
		return err
	}
	if !acquired {
		return nil
	}
	return nil
}

func (p *PartitionEnsurer) runLocked(ctx context.Context) error {
	history := p.store.EnsureOutboxHistoryPartitions(ctx, p.monthsAhead)
	if history != nil {
		p.logger.Warn("ensure outbox history partitions failed", "error", history)
	}
	// The journal does not wait on the history: one failing leaves the other
	// to do its work.
	journal := p.keepJournal(ctx, time.Now())
	if err := errors.Join(history, journal); err != nil {
		p.errors.Add(1)
		return err
	}
	return nil
}

// keepJournal creates the journal days from yesterday through
// journalDaysAhead, so a clock a little behind the database's still has its
// day, and drops the empty days that ended journalDayKept before now.
func (p *PartitionEnsurer) keepJournal(ctx context.Context, now time.Time) error {
	if p.journal == nil {
		return nil
	}
	if err := p.journal.EnsureWorkflowJournalPartitions(ctx, journalPartitionScope, now.AddDate(0, 0, -1), journalDaysAhead+1); err != nil {
		p.logger.Warn("ensure workflow journal partitions failed", "error", err)
		return fmt.Errorf("ensure workflow journal partitions: %w", err)
	}
	dropped, err := p.journal.DropEmptyWorkflowJournalPartitions(ctx, journalPartitionScope, now.Add(-journalDayKept))
	if err != nil {
		p.logger.Warn("drop empty workflow journal partitions failed", "error", err)
		return fmt.Errorf("drop empty workflow journal partitions: %w", err)
	}
	if dropped > 0 {
		p.logger.Info("dropped empty workflow journal partitions", "count", dropped)
	}
	return nil
}

// Compile-time assertion that *store.Queries satisfies the interface.
var (
	_ PartitionEnsurerStore     = (*store.Queries)(nil)
	_ WorkflowJournalPartitions = (*store.Queries)(nil)
)
