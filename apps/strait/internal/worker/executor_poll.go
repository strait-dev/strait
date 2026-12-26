package worker

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"time"

	"github.com/getsentry/sentry-go"
	"github.com/samber/lo"

	"strait/internal/crashpoint"
	"strait/internal/domain"
	"strait/internal/queue"
	"strait/internal/store"
	"strait/internal/telemetry"
)

// claimShutdownGrace is how long a claim in flight may still take once the poll loop is told to
// stop. It stays well inside the default drain timeout.
const claimShutdownGrace = 5 * time.Second

// defaultClaimTimeout is above the default DB_STATEMENT_TIMEOUT (30 s), so a slow statement is ended by the
// server, which rolls it back, and only a server that does not answer is given up on from here.
const defaultClaimTimeout = 35 * time.Second

// claimContext returns the context of one claim. A claim statement cut by the shutdown signal can
// commit without its reply being read, which leaves a running run that nothing executes, so the
// claim outlives ctx by claimShutdownGrace. It ends after timeout in any case: the poll loop waits
// for it, so a server that stops answering would end all claiming. A run that such a claim did
// take is recovered when its lease ends.
func claimContext(ctx context.Context, timeout time.Duration) (context.Context, context.CancelFunc) {
	if timeout <= 0 {
		timeout = defaultClaimTimeout
	}
	claimCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), timeout)
	stop := context.AfterFunc(ctx, func() {
		grace := time.NewTimer(claimShutdownGrace)
		defer grace.Stop()
		select {
		case <-grace.C:
			cancel()
		case <-claimCtx.Done():
		}
	})
	return claimCtx, func() {
		stop()
		cancel()
	}
}

func (e *Executor) poll(ctx context.Context) {
	start := time.Now()
	if e.drain == nil {
		e.drain = newDrainController(e.queueMetrics)
	}
	if e.checkMemoryPressure() {
		e.drain.clear()
		return
	}
	available := max(e.computeAvailable(), 0)
	if available == 0 && !e.pool.hasWorkerCalls() {
		return
	}

	// Short-circuit when the DB circuit breaker is open so
	// we don't pile up goroutines on a slow Postgres.
	if e.dbCircuit != nil && e.dbCircuit.State() == queue.CircuitOpen {
		e.logger.Debug("poll skipped: db circuit open")
		e.drain.clear()
		return
	}

	e.drain.claiming()
	runs, more, ok := e.claimRuns(ctx, available, start)
	e.claimEnded = time.Now()
	e.drain.observe(more)
	if !ok || len(runs) == 0 {
		return
	}
	crashpoint.Hit(crashpoint.WorkerAfterClaim)

	// Capture the claim time as close to DequeueN's return as possible so
	// the ClaimToStart histogram measures the real gap between a run being
	// claimed and user work starting, not the write time of StartedAt (which
	// DequeueN sets inside its UPDATE and is therefore a mix of commit
	// latency and clock skew).
	claimedAt := time.Now()

	e.logger.Debug("dequeued runs", "count", len(runs), "requested", available)
	e.observeClaimed(runs)
	e.submitClaimed(ctx, runs, claimedAt)
	if more.workers > 0 || (more.refill && e.computeAvailable() > 0) {
		// The claim stopped at its batch size, not at the slots. No run has to
		// finish first, so nothing else would ask for the rest of the backlog.
		e.drain.request(ctx)
	}
}

// observeClaimed tells the limit how many calls that it counts are going with the claimed runs.
func (e *Executor) observeClaimed(runs []domain.JobRun) {
	if e.concurrencyLimit == nil {
		return
	}
	calls := len(runs)
	if e.pool.hasWorkerCalls() {
		calls = lo.CountBy(runs, func(run domain.JobRun) bool { return !forWorker(&run) })
	}
	e.concurrencyLimit.ObserveActive(e.pool.ActiveCount() + calls)
}

// claimRuns claims up to available runs through the database circuit. It reports false
// when the claim failed.
func (e *Executor) claimRuns(ctx context.Context, available int, start time.Time) (runs []domain.JobRun, more claimMore, ok bool) {
	var err error

	claimCtx, endClaim := claimContext(ctx, e.claimTimeout)
	defer endClaim()
	dequeueErr := e.dbCircuit.Do(claimCtx, func(innerCtx context.Context) error {
		runs, more, err = e.dequeueRuns(innerCtx, available)
		return err
	})
	if e.metrics != nil {
		e.metrics.DequeueDuration.Record(ctx, time.Since(start).Seconds())
	}
	e.lastClaimed.Store(int64(len(runs)))
	if dequeueErr != nil {
		if errors.Is(dequeueErr, queue.ErrCircuitOpen) {
			e.logger.Debug("poll: db circuit open, skipping")
		} else {
			e.logger.Error("dequeue failed", "error", dequeueErr)
		}
		return nil, claimMore{}, false
	}
	return runs, more, true
}

// submitClaimed hands each claimed run to the pool.
func (e *Executor) submitClaimed(ctx context.Context, runs []domain.JobRun, claimedAt time.Time) {
	for i := range runs {
		run := runs[i]
		if run.StartedAt != nil {
			// The claim stamped the start with the clock of the database.
			run.Clock = domain.ClockSample{Database: *run.StartedAt, Process: claimedAt}
		}
		e.logger.Debug(
			"dequeued run",
			"run_id", run.ID,
			"job_id", run.JobID,
			"project_id", run.ProjectID,
			"attempt", run.Attempt,
			"priority", run.Priority,
		)

		execCtx := telemetry.EnsureSentryHub(context.WithoutCancel(ctx))
		addWorkerRunBreadcrumb(execCtx, "queue.claim", "run claimed", &run, nil, map[string]any{
			"priority": run.Priority,
		})
		if !forWorker(&run) {
			e.pool.submit(execCtx, func() { e.executeClaimed(execCtx, &run, claimedAt) }, e.slotFreed)
			continue
		}
		execCtx, slotTaken := e.awaitSlot(execCtx, &run)
		e.pool.submitWorkerCall(execCtx, func() {
			defer slotTaken()
			e.executeClaimed(execCtx, &run, claimedAt)
		}, e.slotFreed)
	}
}

// forWorker reports whether a claimed run came from the queue of connected workers.
func forWorker(run *domain.JobRun) bool {
	return run.ExecutionMode == domain.ExecutionModeWorker || run.WorkerRoute != domain.WorkerQueueRef{}
}

// executeClaimed is the pool task of one claimed run.
func (e *Executor) executeClaimed(ctx context.Context, run *domain.JobRun, claimedAt time.Time) {
	if e.queueMetrics != nil {
		e.queueMetrics.ClaimToStart.Record(ctx, time.Since(claimedAt).Seconds())
	}
	addWorkerRunBreadcrumb(ctx, "worker.dispatch", "run dispatch starting", run, nil, nil)
	defer func() {
		if r := recover(); r != nil {
			e.failPanickedRun(ctx, run, r)
		}
	}()
	e.execute(ctx, run)
}

// failPanickedRun reports a panic out of a run's execution and ends the run for it.
func (e *Executor) failPanickedRun(ctx context.Context, run *domain.JobRun, recovered any) {
	telemetry.AddSentryBreadcrumb(ctx, "worker.dispatch", "worker panic", map[string]any{
		"run_id":           run.ID,
		"job_id":           run.JobID,
		fieldProjectID:     run.ProjectID,
		fieldAttempt:       run.Attempt,
		fieldExecutionMode: string(run.ExecutionMode),
	})
	hub := sentry.GetHubFromContext(ctx)
	if hub == nil {
		hub = sentry.CurrentHub()
	}
	hub.WithScope(func(scope *sentry.Scope) {
		e.applyWorkerSentryScope(scope, run, map[string]any{
			fieldExecutionMode: string(run.ExecutionMode),
		})
		scope.SetLevel(sentry.LevelFatal)
		hub.Recover(recovered)
	})
	sentry.Flush(2 * time.Second)
	e.logger.Error("panic in executor goroutine", "run_id", run.ID, "panic", recovered)
	// The row of a claimed run says running. The copy in memory takes its end before the write of it, so after
	// a panic in that write it can say more than the row. The fence on the claim refuses a run that did end.
	run.Status = domain.RunStateRunning
	e.handleSystemFailure(store.WithRunClaim(ctx, run.ID, run.ClaimGeneration), run, fmt.Sprintf("panic: %v", recovered))
}

// slotFreed asks for another claim pass for the slot of a finished run.
//
//nolint:contextcheck,nolintlint // the drain outlives the run whose finish asked for it
func (e *Executor) slotFreed() { e.drain.slotFreed(context.Background()) }

// drainWait is how long a drain waits for more slots to open. It is zero once enough are open for a
// claim of its own.
func (e *Executor) drainWait() time.Duration {
	if e.drain.room(e.computeAvailable()) >= drainRoom(e.concurrency(), e.maxDequeueBatchSize) {
		return 0
	}
	return max(drainGap-time.Since(e.claimEnded), drainGather)
}

// concurrency is how many runs may go at once now.
func (e *Executor) concurrency() int {
	limit := e.pool.Concurrency()
	if e.concurrencyLimit != nil {
		limit = min(limit, max(e.concurrencyLimit.CurrentLimit(), 1))
	}
	return limit
}

// checkMemoryPressure returns true (and logs) when heap pressure exceeds the configured threshold.
func (e *Executor) checkMemoryPressure() bool {
	if e.memoryPressureThreshold <= 0 {
		return false
	}
	var memStats runtime.MemStats
	runtime.ReadMemStats(&memStats)
	heapPct := float64(memStats.HeapAlloc) / float64(memStats.Sys) * 100
	if heapPct > e.memoryPressureThreshold {
		e.logger.Warn("memory pressure: skipping dequeue", "heap_pct", heapPct, "threshold", e.memoryPressureThreshold)
		return true
	}
	return false
}

// computeAvailable returns the number of runs that can be dequeued this cycle,
// bounded by pool availability, the adaptive concurrency limit, and the max batch size.
func (e *Executor) computeAvailable() int {
	active, available := e.pool.observedSnapshot()
	if e.concurrencyLimit != nil {
		target := max(e.concurrencyLimit.CurrentLimit(), 1)
		adaptiveAvailable := target - active
		if adaptiveAvailable < available {
			available = adaptiveAvailable
		}
	}
	if e.maxDequeueBatchSize > 0 && available > e.maxDequeueBatchSize {
		available = e.maxDequeueBatchSize
	}
	return available
}
