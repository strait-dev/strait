package worker

import (
	"context"
	"log/slog"
	"maps"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"strait/internal/store"
	"strait/internal/telemetry"
)

type HeartbeatManager struct {
	store               HeartbeatStore
	interval            time.Duration
	activeMu            sync.RWMutex
	active              map[string]time.Time
	claims              map[string]int64  // guarded by activeMu
	stops               map[string]func() // guarded by activeMu
	activeCount         atomic.Int64
	now                 func() time.Time
	consecutiveFailures int
}

func NewHeartbeatManager(s HeartbeatStore, interval time.Duration) *HeartbeatManager {
	return &HeartbeatManager{
		store:    s,
		interval: interval,
		active:   make(map[string]time.Time),
		claims:   make(map[string]int64),
		stops:    make(map[string]func()),
		now:      time.Now,
	}
}

type HeartbeatSender = HeartbeatManager

func (h *HeartbeatManager) Register(runID string) {
	now := h.now()
	h.activeMu.Lock()
	defer h.activeMu.Unlock()
	h.registerLocked(runID, now)
}

// RegisterClaim is Register for a claimed run: its heartbeats stop counting once
// the run moves to a newer claim.
func (h *HeartbeatManager) RegisterClaim(runID string, generation int64) {
	now := h.now()
	h.activeMu.Lock()
	defer h.activeMu.Unlock()
	h.registerLocked(runID, now)
	h.claims[runID] = generation
}

// StopWhenCanceled calls stop at the first beat that finds runID canceled. The
// run must be registered; Deregister forgets stop.
func (h *HeartbeatManager) StopWhenCanceled(runID string, stop func()) {
	h.activeMu.Lock()
	h.stops[runID] = stop
	h.activeMu.Unlock()
}

type canceledRunLister interface {
	ListCanceledRunIDs(ctx context.Context, system store.SystemScope, runIDs []string) ([]string, error)
}

func (h *HeartbeatManager) Deregister(runID string) {
	h.activeMu.Lock()
	delete(h.claims, runID)
	delete(h.stops, runID)
	if _, loaded := h.active[runID]; loaded {
		delete(h.active, runID)
		h.activeCount.Add(-1)
	}
	h.activeMu.Unlock()
}

func (h *HeartbeatManager) ActiveCount() int {
	return int(h.activeCount.Load())
}

func (h *HeartbeatManager) Run(ctx context.Context, runIDs ...string) {
	for _, runID := range runIDs {
		h.Register(runID)
	}
	defer func() {
		for _, runID := range runIDs {
			h.Deregister(runID)
		}
	}()

	ticker := time.NewTicker(h.interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			telemetry.RunRecovered("executor heartbeat", func() { h.flush(ctx) })
		}
	}
}

func (h *HeartbeatManager) registerLocked(runID string, now time.Time) {
	if _, loaded := h.active[runID]; !loaded {
		h.activeCount.Add(1)
	}
	h.active[runID] = now
}

func (h *HeartbeatManager) stopCanceled(ctx context.Context) {
	lister, ok := h.store.(canceledRunLister)
	if !ok {
		return
	}
	h.activeMu.RLock()
	watched := slices.Collect(maps.Keys(h.stops))
	h.activeMu.RUnlock()
	if len(watched) == 0 {
		return
	}
	canceled, err := lister.ListCanceledRunIDs(ctx, store.NewSystemScope("worker-heartbeat"), watched)
	if err != nil {
		slog.Warn("could not look for canceled runs", "run_count", len(watched), "error", err)
		return
	}
	for _, runID := range canceled {
		h.activeMu.Lock()
		stop := h.stops[runID]
		delete(h.stops, runID)
		h.activeMu.Unlock()
		if stop != nil {
			stop()
		}
	}
}

// heartbeatIdleCheck bounds how long shutdown waits for the heartbeat loop once work is done.
const heartbeatIdleCheck = 50 * time.Millisecond

// runWhileBusy is Run for a holder that may still be working when ctx ends: it keeps beating
// until busy reports that no work is left.
func (h *HeartbeatManager) runWhileBusy(ctx context.Context, busy func() bool) {
	h.Run(ctx)

	drainCtx := context.WithoutCancel(ctx)
	beat := time.NewTicker(h.interval)
	defer beat.Stop()
	check := time.NewTicker(heartbeatIdleCheck)
	defer check.Stop()
	for busy() {
		select {
		case <-beat.C:
			telemetry.RunRecovered("executor heartbeat", func() { h.flush(drainCtx) })
		case <-check.C:
		}
	}
}

func (h *HeartbeatManager) flush(ctx context.Context) {
	ids, claims := h.activeRuns()
	if len(ids) == 0 {
		return
	}

	flushCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	start := time.Now()
	err := h.store.BatchUpdateHeartbeat(store.WithRunClaims(flushCtx, claims), ids)
	elapsed := time.Since(start).Seconds()
	h.recordOldestLag(ctx, ids)
	h.stopCanceled(flushCtx)

	if heartbeatFlushDuration != nil {
		heartbeatFlushDuration.Record(ctx, elapsed)
	}

	if err != nil {
		h.consecutiveFailures++
		if heartbeatFlushErrors != nil {
			heartbeatFlushErrors.Add(ctx, 1)
		}
		const warnAfterFailures = 3
		if h.consecutiveFailures >= warnAfterFailures {
			slog.Warn("heartbeat flush failing repeatedly",
				"consecutive_failures", h.consecutiveFailures,
				"run_count", len(ids),
				"error", err,
			)
		}
		return
	}
	h.consecutiveFailures = 0
}

// activeRuns returns the registered runs and the claims they are held with. Both
// come from one read: a run without its claim would beat for whoever holds it now.
func (h *HeartbeatManager) activeRuns() (ids []string, claims map[string]int64) {
	h.activeMu.RLock()
	defer h.activeMu.RUnlock()
	return slices.AppendSeq(make([]string, 0, len(h.active)), maps.Keys(h.active)), maps.Clone(h.claims)
}
