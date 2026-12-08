package scheduler

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"
)

// ReadyRunRepairer repairs ready-run delivery for queue backends whose
// claimability is represented by an external ready-event log.
type ReadyRunRepairer interface {
	ReconcileReadyRuns(ctx context.Context, limit int) (int64, error)
	// ReleaseParkedRuns sends the events of parked runs that have room and
	// were not released by whatever made it.
	ReleaseParkedRuns(ctx context.Context, perJob int) (int64, error)
	// ReleaseGatedRuns releases the runs held behind endpoint gates that have
	// opened, and the probe of each gate that is owed one.
	ReleaseGatedRuns(ctx context.Context) (int64, error)
}

// DefaultReadyRunReconcileInterval is how often the reconciler looks for runs
// that lost their ready event. A run's default start deadline is its job
// timeout plus 60 seconds, so no run expires sooner than 61 seconds after it
// is created. The interval plus queue.ReadyEmitStaleAfter is the longest a
// lost event waits for repair, and it must fit inside that deadline with
// room for a second attempt, or a run lost to a crash expires instead of
// being recovered. A run created with a start deadline shorter than this
// bound can still expire first.
const DefaultReadyRunReconcileInterval = 10 * time.Second

// ReadyRunReconciler periodically re-emits missing ready events for PgQue,
// releases parked runs left behind and releases runs from endpoint gates.
type ReadyRunReconciler struct {
	interval  time.Duration
	logger    *slog.Logger
	repairer  ReadyRunRepairer
	repairMax int
}

// NewReadyRunReconciler creates a reconciler; zero interval defaults to
// DefaultReadyRunReconcileInterval.
func NewReadyRunReconciler(repairer ReadyRunRepairer, interval time.Duration, repairMax int) *ReadyRunReconciler {
	if interval <= 0 {
		interval = DefaultReadyRunReconcileInterval
	}
	if repairMax <= 0 {
		repairMax = 1000
	}
	return &ReadyRunReconciler{
		interval:  interval,
		logger:    slog.Default(),
		repairer:  repairer,
		repairMax: repairMax,
	}
}

func (r *ReadyRunReconciler) Run(ctx context.Context) {
	loop := NewMaintenanceLoop("ready-run-reconciler", r.interval, r.logger, func(loopCtx context.Context) {
		if err := r.reconcileOnce(loopCtx); err != nil {
			r.logger.Error("ready run reconciler failed", "error", err)
		}
	})
	loop.Run(ctx)
}

func (r *ReadyRunReconciler) reconcileOnce(ctx context.Context) error {
	if r.repairer == nil {
		return nil
	}
	repaired, repairErr := r.repairer.ReconcileReadyRuns(ctx, r.repairMax)
	if repairErr != nil {
		repairErr = fmt.Errorf("reconcile pgque ready runs: %w", repairErr)
	}
	if repaired > 0 {
		r.logger.Warn("ready run reconciler: re-emitted pgque ready runs", "count", repaired)
	}
	released, releaseErr := r.repairer.ReleaseParkedRuns(ctx, r.repairMax)
	if releaseErr != nil {
		releaseErr = fmt.Errorf("release parked runs: %w", releaseErr)
	}
	if released > 0 {
		r.logger.Info("ready run reconciler: released parked runs", "count", released)
	}
	gated, gateErr := r.repairer.ReleaseGatedRuns(ctx)
	if gateErr != nil {
		gateErr = fmt.Errorf("release gated runs: %w", gateErr)
	}
	if gated > 0 {
		r.logger.Info("ready run reconciler: released runs from endpoint gates", "count", gated)
	}
	return errors.Join(repairErr, releaseErr, gateErr)
}
