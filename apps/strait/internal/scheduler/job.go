package scheduler

import (
	"cmp"
	"context"
	"log/slog"
	"time"
)

// Job is one periodic pass of the scheduler.
type Job struct {
	// Name names the component in logs, check-ins and shutdown.
	Name string
	// Interval is the time between passes. Zero or less is one second.
	Interval time.Duration
	// AtStart makes a pass before the first tick.
	AtStart bool
	// LockID, when set, is the advisory lock a pass holds, so one scheduler
	// makes it at a time. With a nil Locker the pass runs unlocked.
	LockID int64
	Locker AdvisoryLocker
	// Loop, when set, records the duration, skew and overrun of each ticked
	// pass under this loop label.
	Loop string
	// Pass does the work. A Job with a nil Pass is not registered.
	Pass   func(ctx context.Context) error
	Logger *slog.Logger
}

// Run makes a pass every Interval until ctx ends. A failed pass is logged and
// the next one still runs.
func (j Job) Run(ctx context.Context) {
	if j.Interval <= 0 {
		j.Interval = time.Second
	}
	j.Logger = cmp.Or(j.Logger, slog.Default())
	j.Logger.Info("scheduler job started", "job", j.Name, "interval", j.Interval)
	ticker := time.NewTicker(j.Interval)
	defer ticker.Stop()

	if j.AtStart {
		j.cycle(ctx)
	}
	for {
		select {
		case <-ctx.Done():
			j.Logger.Info("scheduler job stopping", "job", j.Name)
			return
		case scheduledAt := <-ticker.C:
			startedAt := time.Now()
			j.cycle(ctx)
			if j.Loop != "" {
				recordSchedulerLoop(ctx, j.Loop, scheduledAt, startedAt, j.Interval, "tick", 1)
			}
		}
	}
}

// RunOnce makes one pass, unless another scheduler holds its lock.
func (j Job) RunOnce(ctx context.Context) error {
	if j.Pass == nil {
		return nil
	}
	if j.LockID == 0 {
		return j.Pass(ctx)
	}
	_, err := runWithOptionalAdvisoryLock(ctx, j.Locker, j.LockID, j.Pass)
	return err
}

func (j Job) cycle(ctx context.Context) {
	err := runSchedulerCycleCheckInWithError(ctx, j.Interval, func() error {
		return j.RunOnce(ctx)
	})
	if err != nil && ctx.Err() == nil {
		j.Logger.Warn("scheduler job failed", "job", j.Name, "error", err)
	}
}

// WithJobs runs the jobs beside the scheduler's own.
func WithJobs(jobs ...Job) SchedulerOption {
	return func(s *Scheduler) {
		s.jobs = append(s.jobs, jobs...)
	}
}
