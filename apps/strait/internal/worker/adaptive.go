package worker

import (
	"context"
	"log/slog"
	"math"
	"sync"
	"time"
)

// AdaptiveProbe reads what the limit is judged by. utilization is the share of the limit in use,
// and dbPressure says the executor waits too long for a database connection.
type AdaptiveProbe func(ctx context.Context) (queueDepth int, utilization float64, dbPressure bool, err error)

// AdaptiveConcurrency is how many runs the executor has going at once. It starts at the configured
// concurrency, follows the backlog up to max, and returns to where it started when there is
// nothing to do. Only database pressure takes it lower, down to min.
type AdaptiveConcurrency struct {
	min     int
	max     int
	start   int
	current int

	idleChecks int
	// peak is the most runs that were going at once since the last check.
	peak int

	mu sync.Mutex
}

func NewAdaptiveConcurrency(minLimit, maxLimit, initial int) *AdaptiveConcurrency {
	if minLimit < 1 {
		minLimit = 1
	}
	if maxLimit < minLimit {
		maxLimit = minLimit
	}
	if initial < minLimit {
		initial = minLimit
	}
	if initial > maxLimit {
		initial = maxLimit
	}

	return &AdaptiveConcurrency{
		min:     minLimit,
		max:     maxLimit,
		start:   initial,
		current: initial,
	}
}

// deepQueue is the backlog over which the limit doubles.
const deepQueue = 1000

// DepthOfInterest is the backlog the probe has to count up to: a longer one changes no decision, and counting it would
// read every run that waits.
func (a *AdaptiveConcurrency) DepthOfInterest() int {
	return max(deepQueue, a.CurrentLimit()*2) + 1
}

// ObserveActive tells the limit how many runs are going after a claim. The limit is judged by the
// most there were between two checks: at one instant the slots can be empty because their runs
// finished in one batch and the next claim is on its way, while the limit is what holds the
// backlog back.
func (a *AdaptiveConcurrency) ObserveActive(active int) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.peak = max(a.peak, active)
}

// PeakUtilization is the largest share of the limit that was in use since the last call, counting
// active, the runs going now.
func (a *AdaptiveConcurrency) PeakUtilization(active int) float64 {
	a.mu.Lock()
	defer a.mu.Unlock()
	peak := max(a.peak, active)
	a.peak = 0
	return float64(peak) / float64(a.current)
}

// WorkerShare is how many of total calls of workers may go on: all of them, or while the database holds the limit under
// where it started, the same share of them.
func (a *AdaptiveConcurrency) WorkerShare(total int) int {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.workerShare(total)
}

// ObserveWorkers tells the limit that active calls of workers are going, of the total their slots have room for. Under
// pressure they count as the same share of the limit, so it grows back also when workers do all the work.
func (a *AdaptiveConcurrency) ObserveWorkers(active, total int) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.current < a.start {
		allowed := a.workerShare(total)
		a.peak = max(a.peak, min(active, allowed)*a.current/allowed)
	}
}

func (a *AdaptiveConcurrency) CurrentLimit() int {
	a.mu.Lock()
	defer a.mu.Unlock()

	return a.current
}

func (a *AdaptiveConcurrency) Observe(queueDepth int, utilization float64) int {
	return a.ObserveWithPressure(queueDepth, utilization, false)
}

func (a *AdaptiveConcurrency) ObserveWithPressure(queueDepth int, utilization float64, dbPressure bool) int {
	a.mu.Lock()
	defer a.mu.Unlock()

	current := a.current
	if dbPressure {
		dec := max(int(math.Ceil(float64(current)*0.33)), 1)
		a.current = max(current-dec, a.min)
		a.idleChecks = 0
		return a.current
	}

	// Scale up: tiered by queue depth severity.
	if queueDepth > current*2 && utilization > 0.70 {
		factor := 0.25 // 25% increase on mild backlog
		if queueDepth > deepQueue {
			factor = 1.0 // Double on deep queue
		} else if queueDepth > 100 {
			factor = 0.50 // 50% increase on moderate queue
		}
		inc := max(int(math.Ceil(float64(current)*factor)), 1)
		a.current = min(current+inc, a.max)
		a.idleChecks = 0
		return a.current
	}

	// Scale down only when real work is running at low utilization, and not below the limit the
	// process started with: a limit that is not used costs nothing, and the next burst would meet
	// one that takes several checks to grow back. A fully idle pool is cold-start capacity, not
	// evidence that workers should be shed.
	if queueDepth == 0 && utilization > 0 && utilization < 0.20 {
		a.idleChecks++
		if a.idleChecks >= 2 {
			dec := max(int(math.Ceil(float64(current)*0.33)), 1)
			a.current = min(current, max(current-dec, a.start))
			a.idleChecks = 0
		}
		return a.current
	}

	a.idleChecks = 0
	return a.current
}

func (a *AdaptiveConcurrency) Run(ctx context.Context, interval time.Duration, probe AdaptiveProbe, logger *slog.Logger) {
	if probe == nil {
		return
	}
	if interval <= 0 {
		interval = 10 * time.Second
	}
	if logger == nil {
		logger = slog.Default()
	}

	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			queueDepth, utilization, dbPressure, err := probe(ctx)
			if err != nil {
				logger.Warn("adaptive concurrency probe failed", "error", err)
				continue
			}

			before := a.CurrentLimit()
			after := a.ObserveWithPressure(queueDepth, utilization, dbPressure)
			if after != before {
				logger.Info("adaptive concurrency updated", "previous", before, "current", after, "queue_depth", queueDepth, "utilization", utilization, "db_pressure", dbPressure)
			}
		}
	}
}

// workerShare is WorkerShare for a caller that holds mu.
func (a *AdaptiveConcurrency) workerShare(total int) int {
	if a.current >= a.start {
		return total
	}
	return max(int(math.Ceil(float64(total)*float64(a.current)/float64(a.start))), 1)
}
