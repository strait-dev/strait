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

// heartbeatKey names one attempt that beats. A run can have two in one process: when an attempt
// stalls past its lease the run is taken back and can be claimed here again, and the end of the old
// attempt must leave the beats of the new one alone. The generation is 0 for a run without a claim.
type heartbeatKey struct {
	runID      string
	generation int64
}

// heldAttempt is an attempt that beats.
type heldAttempt struct {
	since time.Time
	// stop, when set, ends the call of the attempt.
	stop func()
}

type HeartbeatManager struct {
	store               HeartbeatStore
	interval            time.Duration
	activeMu            sync.RWMutex
	active              map[heartbeatKey]heldAttempt // guarded by activeMu
	activeCount         atomic.Int64
	now                 func() time.Time
	consecutiveFailures int
}

func NewHeartbeatManager(s HeartbeatStore, interval time.Duration) *HeartbeatManager {
	return &HeartbeatManager{
		store:    s,
		interval: interval,
		active:   make(map[heartbeatKey]heldAttempt),
		now:      time.Now,
	}
}

type HeartbeatSender = HeartbeatManager

// Register is RegisterClaim for a run held without a claim: its heartbeats count for whichever
// claim is open.
func (h *HeartbeatManager) Register(runID string) { h.RegisterClaim(runID, 0) }

// RegisterClaim starts the heartbeats of the attempt that generation claimed. They stop counting
// once the run moves to a newer claim.
func (h *HeartbeatManager) RegisterClaim(runID string, generation int64) {
	key := heartbeatKey{runID: runID, generation: generation}
	now := h.now()
	h.activeMu.Lock()
	defer h.activeMu.Unlock()
	if _, held := h.active[key]; !held {
		h.activeCount.Add(1)
	}
	h.active[key] = heldAttempt{since: now}
}

// StopWhenCanceled calls stop at the first beat that finds the run canceled. The attempt must be
// registered; Deregister forgets stop.
func (h *HeartbeatManager) StopWhenCanceled(runID string, generation int64, stop func()) {
	key := heartbeatKey{runID: runID, generation: generation}
	h.activeMu.Lock()
	defer h.activeMu.Unlock()
	if attempt, held := h.active[key]; held {
		attempt.stop = stop
		h.active[key] = attempt
	}
}

type canceledRunLister interface {
	ListCanceledRunIDs(ctx context.Context, system store.SystemScope, runIDs []string) ([]string, error)
}

// Deregister ends the heartbeats of one attempt, and leaves any other attempt of the run alone.
func (h *HeartbeatManager) Deregister(runID string, generation int64) {
	key := heartbeatKey{runID: runID, generation: generation}
	h.activeMu.Lock()
	defer h.activeMu.Unlock()
	if _, held := h.active[key]; held {
		delete(h.active, key)
		h.activeCount.Add(-1)
	}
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
			h.Deregister(runID, 0)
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

func (h *HeartbeatManager) stopCanceled(ctx context.Context) {
	lister, ok := h.store.(canceledRunLister)
	if !ok {
		return
	}
	watched := h.watchedRuns()
	if len(watched) == 0 {
		return
	}
	canceled, err := lister.ListCanceledRunIDs(ctx, store.NewSystemScope("worker-heartbeat"), watched)
	if err != nil {
		slog.Warn("could not look for canceled runs", "run_count", len(watched), "error", err)
		return
	}
	if len(canceled) == 0 {
		return
	}
	for _, stop := range h.takeStops(canceled) {
		stop()
	}
}

// watchedRuns are the runs that have an attempt to stop when they are canceled, each once.
func (h *HeartbeatManager) watchedRuns() []string {
	h.activeMu.RLock()
	defer h.activeMu.RUnlock()
	var watched []string
	for key, attempt := range h.active {
		if attempt.stop != nil {
			watched = append(watched, key.runID)
		}
	}
	slices.Sort(watched)
	return slices.Compact(watched)
}

// takeStops returns what stops the attempts of runIDs. Each is given out once.
func (h *HeartbeatManager) takeStops(runIDs []string) []func() {
	h.activeMu.Lock()
	defer h.activeMu.Unlock()
	var stops []func()
	for key, attempt := range h.active {
		if attempt.stop != nil && slices.Contains(runIDs, key.runID) {
			stops = append(stops, attempt.stop)
			attempt.stop = nil
			h.active[key] = attempt
		}
	}
	return stops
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
	h.recordOldestLag(ctx)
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

// activeRuns returns the registered runs and the claims they are held with. Both come from one
// read: a run without its claim would beat for whoever holds it now. A run with two attempts beats
// for the newer one, which is the only one that can still hold it.
func (h *HeartbeatManager) activeRuns() (ids []string, claims map[string]int64) {
	h.activeMu.RLock()
	defer h.activeMu.RUnlock()
	claims = make(map[string]int64, len(h.active))
	for key := range h.active {
		claims[key.runID] = max(claims[key.runID], key.generation)
	}
	return slices.AppendSeq(make([]string, 0, len(claims)), maps.Keys(claims)), claims
}
