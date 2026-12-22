package worker

import (
	"context"
	"fmt"
	"time"

	"github.com/leonardomso/tick"
)

// doPoll runs one poll on the goroutine of Run, so no poll is under way once done is closed.
func (e *Executor) doPoll(ctx context.Context, trigger string) {
	e.pollInFlight.Add(1)
	defer e.pollInFlight.Add(-1)
	recordExecutorPoll(ctx, e.queueMetrics, trigger)
	e.poll(ctx)
}

const (
	// wakeBacklogClaims is how many runs a poll claims for the next gap to double.
	wakeBacklogClaims = 16
	// wakeIdleClaims is how many or fewer runs a poll claims for the next gap to halve.
	wakeIdleClaims = 4
)

// nextWakePollGap is the gap after a poll that claimed the given number of runs: wider while polls
// fill up, back toward base as they do not.
func nextWakePollGap(gap, base, ceiling time.Duration, claimed int) time.Duration {
	if base <= 0 {
		return 0
	}
	ceiling = max(ceiling, base)
	switch {
	case claimed >= wakeBacklogClaims:
		return min(gap*2, ceiling)
	case claimed <= wakeIdleClaims:
		return max(gap/2, base)
	default:
		return gap
	}
}

// shutdownWaitTimeout is how long Shutdown waits for each group of goroutines.
const shutdownWaitTimeout = 10 * time.Second

// Run starts the heartbeat manager, event loop, and polling loop. Blocks until ctx is canceled.
func (e *Executor) Run(ctx context.Context) {
	e.runStarted.Store(true)

	// Heartbeats outlive ctx. They are canceled only once the last poll has returned, and then
	// end when the pool is idle, so a run that drains through shutdown keeps its claim.
	beatCtx, stopBeats := context.WithCancel(context.WithoutCancel(ctx)) //nolint:gosec,nolintlint // canceled below

	defer func() {
		stopBeats()
		close(e.done)
	}()

	e.logger.Info("executor started", "poll_interval", e.pollInterval)

	e.startBackground(beatCtx)

	if e.drain == nil {
		e.drain = newDrainController(e.queueMetrics)
	}
	loop := e.newPollLoop()
	defer loop.stop()

	for {
		select {
		case <-ctx.Done():
			e.logger.Info("executor stopping")
			return
		case <-e.stop:
			e.logger.Info("executor stopping")
			return
		case _, ok := <-e.wake:
			if !ok {
				e.wake = nil
				continue
			}
			loop.woken(ctx)
		case <-loop.wakeDue:
			loop.wakeDue = nil
			loop.poll(ctx, executorPollTriggerExternal)
		case <-e.drain.wakeChan():
			loop.drainAsked(ctx)
		case <-loop.drainDue:
			loop.poll(ctx, executorPollTriggerDrain)
		case <-loop.degradedCh:
			loop.enterDegraded(ctx)
		case <-loop.ticker.C:
			loop.poll(ctx, executorPollTriggerTicker)
		}
	}
}

// startBackground starts the heartbeat, which beats until beatCtx ends and the pool is idle, and
// the event loop, which ends after it. The scope has a context that cannot end: it would start no
// task under one that has ended, and a drain cancels neither loop.
func (e *Executor) startBackground(beatCtx context.Context) {
	e.background = tick.Open(context.WithoutCancel(beatCtx), tick.NoLimit)
	e.background.Go("executor heartbeat", func(context.Context) (tick.None, error) {
		e.heartbeat.runWhileBusy(beatCtx, e.pool.busy)
		// No poll can hand the pool more work by now, and only that work emits events, so the
		// idle pool is the first point where closing the channel drops none.
		close(e.eventCh)
		return tick.None{}, nil
	})
	e.background.Go("executor events", func(context.Context) (tick.None, error) {
		e.runEventLoop()
		return tick.None{}, nil
	})
}

// pollLoop is the state of one Run's polling. Only Run's goroutine uses it.
//
// Every poll costs the database the same fixed statements whether it claims one run or a
// hundred, so polls that wakes cause are kept at least a gap apart, and the wakes between
// them become one poll at the end of the gap. The first wake after a quiet spell polls at
// once. The gap starts at wakePollGap, which keeps the start of a run short, and doubles up
// to wakePollGapMax while polls claim many runs (a backlog is building, so a poll is worth
// waiting for), then halves back as they claim few.
type pollLoop struct {
	e              *Executor
	ticker         *time.Ticker
	degradedCh     <-chan struct{}
	inDegradedMode bool
	gap            time.Duration
	lastPoll       time.Time
	wakeDue        <-chan time.Time
	wakeTimer      *time.Timer
	// drainDue fires at the end of the gap a drain waits out; see drainWait.
	drainDue   <-chan time.Time
	drainTimer *time.Timer
}

func (e *Executor) newPollLoop() *pollLoop {
	loop := &pollLoop{e: e, ticker: time.NewTicker(e.pollInterval), gap: e.wakePollGap}
	if e.degraded != nil {
		loop.degradedCh = e.degraded.Degraded()
	}
	return loop
}

func (l *pollLoop) stop() {
	if l.wakeTimer != nil {
		l.wakeTimer.Stop()
	}
	l.clearDrain()
	l.ticker.Stop()
}

func (l *pollLoop) clearDrain() {
	if l.drainTimer != nil {
		l.drainTimer.Stop()
	}
	l.drainDue = nil
}

// drainAsked polls for a backlog once enough slots are open, or at the end of the gap.
func (l *pollLoop) drainAsked(ctx context.Context) {
	wait := l.e.drainWait()
	if wait <= 0 {
		l.poll(ctx, executorPollTriggerDrain)
		return
	}
	if l.drainDue == nil {
		l.drainTimer = time.NewTimer(wait)
		l.drainDue = l.drainTimer.C
	}
}

func (l *pollLoop) poll(ctx context.Context, trigger string) {
	e := l.e
	// Any poll sees every open slot, so none is left for a drain to come back for.
	l.clearDrain()
	l.lastPoll = time.Now()
	e.doPoll(ctx, trigger)
	l.gap = nextWakePollGap(l.gap, e.wakePollGap, e.wakePollGapMax, int(e.lastClaimed.Load()))
}

// woken polls for a wake, now or at the end of the gap. A wake also ends degraded mode.
func (l *pollLoop) woken(ctx context.Context) {
	e := l.e
	if l.inDegradedMode {
		l.ticker.Reset(e.pollInterval)
		l.inDegradedMode = false
		if e.degraded != nil {
			l.degradedCh = e.degraded.Degraded()
		}
		e.logger.Info("executor restored normal poll interval after wake reconnect")
	}
	if wait := l.gap - time.Since(l.lastPoll); wait > 0 {
		if l.wakeDue == nil {
			l.wakeTimer = time.NewTimer(wait)
			l.wakeDue = l.wakeTimer.C
		}
		return
	}
	l.poll(ctx, executorPollTriggerExternal)
}

func (l *pollLoop) enterDegraded(ctx context.Context) {
	e := l.e
	l.ticker.Reset(e.degradedPollInterval)
	l.inDegradedMode = true
	l.degradedCh = nil
	e.logger.Warn("executor entering degraded mode: fast polling engaged",
		"degraded_poll_interval", e.degradedPollInterval,
	)
	l.poll(ctx, executorPollTriggerDegraded)
}

// Drain shuts the executor and its pool down in the order that loses no claimed run. Claiming
// stops first, so a poll in flight still hands its runs to a running pool; the pool then finishes
// them; the executor's background work goes last. poolErr reports runs still in flight when ctx
// ended, which lease recovery picks up.
func (e *Executor) Drain(ctx context.Context) (poolErr, err error) {
	e.stopClaiming(ctx)
	// The pool's tasks wait on their completions, so none is held for a window from here on.
	if e.completions != nil {
		e.completions.hurry()
	}
	poolErr = e.pool.Shutdown(ctx)
	e.endRetries()
	return poolErr, e.Shutdown(ctx)
}

// endRetries ends the retries of waitUnsent. A drain calls it once its pool is empty or its budget is
// spent, because the context of a run outlives the signal.
func (e *Executor) endRetries() {
	e.drainedOnce.Do(func() {
		if e.drained != nil {
			close(e.drained)
		}
	})
}

// stopClaiming ends the poll loop and waits, until ctx ends, for the poll in flight.
func (e *Executor) stopClaiming(ctx context.Context) {
	e.stopOnce.Do(func() {
		close(e.stop)
	})
	if !e.runStarted.Load() {
		return
	}
	select {
	case <-ctx.Done():
	case <-e.done:
	}
}

func (e *Executor) Shutdown(ctx context.Context) error {
	e.stopOnce.Do(func() {
		close(e.stop)
	})

	// Completions can also come from outside the pool (a worker's result); every one held is
	// written before this returns, while the database pool is open.
	if e.completions != nil {
		if err := e.completions.drain(ctx); err != nil {
			return fmt.Errorf("drain run completions: %w", err)
		}
	}

	if !e.runStarted.Load() {
		return nil
	}

	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-e.done:
	}

	if err := e.awaitShutdown(ctx, e.handoffs.Wait, "timed out waiting for in-flight pipeline callbacks"); err != nil {
		return err
	}
	// Wait for any in-flight run cost records.
	if err := e.awaitShutdown(ctx, e.costRecordWG.Wait, "timed out waiting for in-flight run cost records"); err != nil {
		return err
	}
	return e.awaitShutdown(ctx, e.background.Drain, "timed out waiting for executor background goroutines")
}

// awaitShutdown waits for a group of goroutines, giving up with a warning after
// shutdownWaitTimeout. It returns an error only when ctx ends first. wait cancels nothing and
// returns when its context ends.
func (e *Executor) awaitShutdown(ctx context.Context, wait func(context.Context) error, timeoutMsg string) error {
	waitCtx, stop := context.WithTimeout(ctx, shutdownWaitTimeout)
	defer stop()
	err := wait(waitCtx)
	switch {
	case err == nil:
		return nil
	case ctx.Err() != nil:
		return ctx.Err()
	case waitCtx.Err() != nil:
		e.logger.Warn(timeoutMsg, "error", err)
	default:
		e.logger.Error("executor background goroutine failed", "error", err)
	}
	return nil
}
