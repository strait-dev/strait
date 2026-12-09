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

	ticker := time.NewTicker(e.pollInterval)
	defer ticker.Stop()

	var degradedCh <-chan struct{}
	if e.degraded != nil {
		degradedCh = e.degraded.Degraded()
	}
	if e.drain == nil {
		e.drain = newDrainController(e.queueMetrics)
	}
	inDegradedMode := false

	// Every poll costs the database the same fixed statements whether it claims one run or a
	// hundred, so polls that wakes cause are kept at least a gap apart, and the wakes between
	// them become one poll at the end of the gap. The first wake after a quiet spell polls at
	// once. The gap starts at wakePollGap, which keeps the start of a run short, and doubles up
	// to wakePollGapMax while polls claim many runs (a backlog is building, so a poll is worth
	// waiting for), then halves back as they claim few.
	gap := e.wakePollGap
	var lastPoll time.Time
	var wakeDue <-chan time.Time
	var wakeTimer *time.Timer
	defer func() {
		if wakeTimer != nil {
			wakeTimer.Stop()
		}
	}()
	poll := func(trigger string) {
		lastPoll = time.Now()
		e.doPoll(ctx, trigger)
		gap = nextWakePollGap(gap, e.wakePollGap, e.wakePollGapMax, int(e.lastClaimed.Load()))
	}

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
			if inDegradedMode {
				ticker.Reset(e.pollInterval)
				inDegradedMode = false
				if e.degraded != nil {
					degradedCh = e.degraded.Degraded()
				}
				e.logger.Info("executor restored normal poll interval after wake reconnect")
			}
			if wait := gap - time.Since(lastPoll); wait > 0 {
				if wakeDue == nil {
					wakeTimer = time.NewTimer(wait)
					wakeDue = wakeTimer.C
				}
				continue
			}
			poll(executorPollTriggerExternal)
		case <-wakeDue:
			wakeDue = nil
			poll(executorPollTriggerExternal)
		case <-e.drain.wakeChan():
			poll(executorPollTriggerDrain)
		case <-degradedCh:
			ticker.Reset(e.degradedPollInterval)
			inDegradedMode = true
			degradedCh = nil
			e.logger.Warn("executor entering degraded mode: fast polling engaged",
				"degraded_poll_interval", e.degradedPollInterval,
			)
			poll(executorPollTriggerDegraded)
		case <-ticker.C:
			poll(executorPollTriggerTicker)
		}
	}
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
	return poolErr, e.Shutdown(ctx)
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

	callbackDone := make(chan struct{})
	var callbackWaitWG conc.WaitGroup
	callbackWaitWG.Go(func() {
		e.callbackWG.Wait()
		close(callbackDone)
	})

	callbackTimeout := time.NewTimer(10 * time.Second)
	defer callbackTimeout.Stop()
	select {
	case <-callbackDone:
	case <-callbackTimeout.C:
		e.logger.Warn("timed out waiting for in-flight workflow callbacks")
	case <-ctx.Done():
		return ctx.Err()
	}

	// Wait for any in-flight run cost records.
	costDone := make(chan struct{})
	var costWaitWG conc.WaitGroup
	costWaitWG.Go(func() {
		e.costRecordWG.Wait()
		close(costDone)
	})

	costTimeout := time.NewTimer(10 * time.Second)
	defer costTimeout.Stop()
	select {
	case <-costDone:
	case <-costTimeout.C:
		e.logger.Warn("timed out waiting for in-flight run cost records")
	case <-ctx.Done():
		return ctx.Err()
	}

	bgDone := make(chan struct{})
	var bgWaitWG conc.WaitGroup
	bgWaitWG.Go(func() {
		e.bgWG.Wait()
		close(bgDone)
	})

	bgTimeout := time.NewTimer(10 * time.Second)
	defer bgTimeout.Stop()
	select {
	case <-bgDone:
	case <-bgTimeout.C:
		e.logger.Warn("timed out waiting for executor background goroutines")
	case <-ctx.Done():
		return ctx.Err()
	}

	return nil
}
