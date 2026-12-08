package scheduler

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"strait/internal/domain"
	"strait/internal/store"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

// Runs held on job dependencies.
//
// A run created while its job's dependencies are unmet waits, never started. The process that ends
// the dependency's run lists the held runs and queues those whose dependencies are now met, after
// its commit (workflow.StepCallback.OnJobRunTerminal). That pass is the fast path and is not
// enough alone: the process may stop between the commit and the pass, a trigger may read the gate
// before the dependency ends and insert after the pass has listed, and the pass lists only the
// oldest 1000 held runs whatever dependency each waits on. This sweep is the repair: one leader
// pages every held run and queues the ones whose dependencies are met. specs/depwait models both.

// dependencyReleaseLockID makes one process the leader of the sweep. The lock lasts as long as its
// session, which store.RunWithAdvisoryLock keeps alive and watches, so a leader whose session died
// stops and a standby takes over.
const dependencyReleaseLockID int64 = 900_100_070

const (
	defaultDependencyReleaseInterval     = 5 * time.Second
	defaultDependencyReleasePageSize     = 200
	defaultDependencyReleasePagesPerPass = 5
)

// DependencyReleaseStore is what the sweep needs from the database.
type DependencyReleaseStore interface {
	ListHeldRuns(ctx context.Context, system store.SystemScope, after *store.HeldRunCursor, limit int) ([]domain.JobRun, error)
	AreJobDependenciesSatisfied(ctx context.Context, run *domain.JobRun) (bool, error)
	UpdateRunStatus(ctx context.Context, id string, from, to domain.RunStateName, fields map[string]any) error
}

var _ DependencyReleaseStore = (*store.Queries)(nil)

// DependencyReleaseConfig tunes the sweep. A zero field takes its default.
type DependencyReleaseConfig struct {
	// Interval is the time between passes.
	Interval time.Duration
	// PageSize is how many held runs one read lists.
	PageSize int
	// PagesPerPass bounds the reads of one pass, so a large backlog is read over several passes.
	PagesPerPass int
	Logger       *slog.Logger
}

// DependencyRelease queues the runs held on job dependencies whose dependencies are met.
type DependencyRelease struct {
	store        DependencyReleaseStore
	locker       AdvisoryLocker
	interval     time.Duration
	pageSize     int
	pagesPerPass int
	logger       *slog.Logger

	// cursor is the last held run the previous pass read. Only the loop touches it.
	cursor *store.HeldRunCursor
}

// NewDependencyRelease builds the sweep over s.
func NewDependencyRelease(s DependencyReleaseStore, cfg DependencyReleaseConfig) *DependencyRelease {
	d := &DependencyRelease{
		store:        s,
		interval:     cfg.Interval,
		pageSize:     cfg.PageSize,
		pagesPerPass: cfg.PagesPerPass,
		logger:       cfg.Logger,
	}
	if d.interval <= 0 {
		d.interval = defaultDependencyReleaseInterval
	}
	if d.pageSize <= 0 {
		d.pageSize = defaultDependencyReleasePageSize
	}
	if d.pagesPerPass <= 0 {
		d.pagesPerPass = defaultDependencyReleasePagesPerPass
	}
	if d.logger == nil {
		d.logger = slog.Default()
	}
	return d
}

// WithAdvisoryLocker makes the sweep run in one process at a time.
func (d *DependencyRelease) WithAdvisoryLocker(locker AdvisoryLocker) *DependencyRelease {
	d.locker = locker
	return d
}

// WithDependencyRelease runs the sweep with the scheduler.
func WithDependencyRelease(d *DependencyRelease) SchedulerOption {
	return func(s *Scheduler) {
		s.dependencyRelease = d
	}
}

// Run sweeps every interval until ctx is canceled.
func (d *DependencyRelease) Run(ctx context.Context) {
	NewMaintenanceLoop("dependency-release", d.interval, d.logger, func(ctx context.Context) {
		if _, err := d.RunOnce(ctx); err != nil && ctx.Err() == nil {
			d.logger.Warn("dependency release failed", "error", err)
		}
	}).Run(ctx)
}

// RunOnce makes one pass when this process leads and returns how many runs it queued. A process
// that does not lead reads and writes nothing, and forgets where it stopped.
func (d *DependencyRelease) RunOnce(ctx context.Context) (int, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "scheduler.DependencyRelease.RunOnce")
	defer span.End()

	var released int
	acquired, err := runWithOptionalAdvisoryLock(ctx, d.locker, dependencyReleaseLockID, func(ctx context.Context) error {
		var passErr error
		released, passErr = d.pass(ctx)
		return passErr
	})
	if !acquired {
		d.cursor = nil
	}
	span.SetAttributes(attribute.Bool("leader", acquired), attribute.Int("released", released))
	if released > 0 {
		schedulerMetrics.swept.Add(ctx, int64(released), metric.WithAttributes(
			attribute.String("loop", "dependency_release"),
			attribute.String("kind", "held_run"),
		))
		d.logger.Warn("dependency release queued held runs the terminal callback left", "count", released)
	}
	if err != nil {
		span.RecordError(err)
	}
	return released, err
}

// pass reads up to pagesPerPass pages from the cursor and queues the satisfied runs of each.
func (d *DependencyRelease) pass(ctx context.Context) (int, error) {
	system := store.NewSystemScope("dependency_release")
	var (
		released int
		errs     []error
	)
	for range d.pagesPerPass {
		if ctx.Err() != nil {
			break
		}
		page, err := d.store.ListHeldRuns(ctx, system, d.cursor, d.pageSize)
		if err != nil {
			return released, errors.Join(append(errs, fmt.Errorf("list held runs: %w", err))...)
		}
		moved, pageErrs, err := d.release(ctx, page)
		released += moved
		errs = append(errs, pageErrs...)
		if err != nil {
			// The cursor stays on this page: a move that did not commit is read again.
			return released, errors.Join(append(errs, err)...)
		}
		if len(page) < d.pageSize {
			d.cursor = nil
			break
		}
		last := page[len(page)-1]
		d.cursor = &store.HeldRunCursor{CreatedAt: last.CreatedAt, ID: last.ID}
	}
	return released, errors.Join(errs...)
}

// release queues the runs of the page whose dependencies are met, in one batch. The write is
// fenced on the state, so a run that moved on since it was read answers a conflict, which is no
// release and no failure. The second result holds what went wrong with single runs. The third
// is a failure of the batch.
func (d *DependencyRelease) release(ctx context.Context, page []domain.JobRun) (int, []error, error) {
	var (
		released int
		errs     []error
	)
	for i := range page {
		if err := ctx.Err(); err != nil {
			return released, errs, err
		}
		run := &page[i]
		satisfied, err := d.store.AreJobDependenciesSatisfied(ctx, run)
		if err != nil {
			errs = append(errs, fmt.Errorf("dependencies of run %s: %w", run.ID, err))
			continue
		}
		if !satisfied {
			continue
		}
		// The move holds only while the run has never started: a run that was queued, started and
		// opened a wait since the page was read is waiting again, and is not this sweep's to queue.
		err = d.store.UpdateRunStatus(store.WithRunNeverStarted(ctx, run.ID), run.ID,
			domain.RunStateWaiting, domain.RunStateQueued, nil)
		switch {
		case err == nil:
			released++
		case errors.Is(err, store.ErrRunConflict):
		default:
			// The page is read again from the start of the pass that follows.
			return released, errs, fmt.Errorf("queue run %s: %w", run.ID, err)
		}
	}
	return released, errs, nil
}
