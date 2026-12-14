package worker

import (
	"context"
	"fmt"
	"time"

	"github.com/sourcegraph/conc"
)

// doPoll wraps a single poll cycle with proper WaitGroup tracking via
// defer so that pollWG.Done is always called even if poll panics.
func (e *Executor) doPoll(ctx context.Context, trigger string) {
	e.pollWG.Add(1)
	e.pollInFlight.Add(1)
	defer e.pollWG.Done()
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
		stopBeats() // Before pollWG.Wait, or shutdown can deadlock.
		close(e.done)
		e.pollWG.Wait()
	}()

	e.logger.Info("executor started", "poll_interval", e.pollInterval)

	e.bgWG.Go(func() {
		e.heartbeat.runWhileBusy(beatCtx, e.pool.busy)
		// No poll can hand the pool more work by now, and only that work emits events, so the
		// idle pool is the first point where closing the channel drops none.
		close(e.eventCh)
	})
	e.bgWG.Go(e.runEventLoop)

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
			loop.poll(ctx, executorPollTriggerDrain)
		case <-loop.degradedCh:
			loop.enterDegraded(ctx)
		case <-loop.ticker.C:
			loop.poll(ctx, executorPollTriggerTicker)
		}
	}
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
	l.ticker.Stop()
}

func (l *pollLoop) poll(ctx context.Context, trigger string) {
	e := l.e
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

	e.pollWG.Wait()

	if err := e.awaitShutdown(ctx, &e.callbackWG, "timed out waiting for in-flight workflow callbacks"); err != nil {
		return err
	}
	// Wait for any in-flight run cost records.
	if err := e.awaitShutdown(ctx, &e.costRecordWG, "timed out waiting for in-flight run cost records"); err != nil {
		return err
	}
	return e.awaitShutdown(ctx, &e.bgWG, "timed out waiting for executor background goroutines")
}

// awaitShutdown waits for group, giving up with a warning after shutdownWaitTimeout. It
// returns an error only when ctx ends first.
func (e *Executor) awaitShutdown(ctx context.Context, group interface{ Wait() }, timeoutMsg string) error {
	done := make(chan struct{})
	var waiter conc.WaitGroup
	waiter.Go(func() {
		group.Wait()
		close(done)
	})

	timeout := time.NewTimer(shutdownWaitTimeout)
	defer timeout.Stop()
	select {
	case <-done:
	case <-timeout.C:
		e.logger.Warn(timeoutMsg)
	case <-ctx.Done():
		return ctx.Err()
	}
	return nil
}
