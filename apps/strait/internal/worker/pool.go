package worker

import (
	"context"
	"log/slog"
	"math"
	"sync/atomic"
	"time"

	"github.com/leonardomso/tick"
	"github.com/leonardomso/tick/pool"
)

// Pool runs the calls of the executor, at most concurrency at once. The rest wait in a queue. With
// WithWorkerCalls, that many calls of connected workers go on beside them and take none of those slots.
// It never cancels a call: one that is under way at a customer, or still in the queue, goes on
// after a Shutdown that ran out of time.
type Pool struct {
	inner       *pool.Pool
	concurrency int
	// taken is the tasks submitted and not yet returned. The counters of inner still include a
	// task while its last deferred call runs, so they cannot say when a slot is free.
	taken atomic.Int64
	// workerCalls is how many calls of workers have slots of their own, and workerTaken those in use.
	workerCalls int
	workerTaken atomic.Int64
	// stopped is set before inner closes. A task that comes later is in no counter.
	stopped atomic.Bool
}

// PoolOption configures optional pool behaviour.
type PoolOption func(*poolConfig)

type poolConfig struct {
	queueSize   int
	workerCalls int
}

// MaxWorkerCalls is how many calls of connected workers one process has going at most. The open slots of the
// workers are the bound that is met; this one keeps the memory of a process finite when a fleet has more.
const MaxWorkerCalls = 2000

// WithWorkerCalls gives the runs of connected workers n slots of their own. Such a run waits for a worker, which has
// slots itself, and costs this process little more than memory.
func WithWorkerCalls(n int) PoolOption {
	return func(c *poolConfig) { c.workerCalls = max(n, 0) }
}

// WithQueueSize sets a bounded task queue for backpressure. When the queue
// is full, Submit blocks until a slot opens or the pool stops.
// A value ≤ 0 means unbounded (the default).
func WithQueueSize(n int) PoolOption {
	return func(c *poolConfig) { c.queueSize = n }
}

// unboundedQueue is a queue that is never full. It takes memory only for the tasks in it.
const unboundedQueue = math.MaxInt

// NewPool creates a pool with the given concurrency limit and options.
func NewPool(concurrency int, opts ...PoolOption) *Pool {
	if concurrency < 1 {
		concurrency = 1
	}

	cfg := poolConfig{}
	for _, o := range opts {
		o(&cfg)
	}

	queue := unboundedQueue
	if cfg.queueSize > 0 {
		queue = cfg.queueSize
	}

	return &Pool{
		inner:       pool.New("run dispatch", pool.Policy{Workers: concurrency + cfg.workerCalls, Queue: queue}),
		concurrency: concurrency,
		workerCalls: cfg.workerCalls,
	}
}

// Submit schedules work on the pool. With the default unbounded queue,
// this returns immediately. With WithQueueSize, it blocks if the queue
// is full. The ctx check before Submit is a best-effort guard; once
// Submit is called, the task is queued regardless of later cancellation.
func (p *Pool) Submit(ctx context.Context, fn func()) {
	p.submit(ctx, fn, nil)
}

// Concurrency is the most calls the pool runs at once, the workers' own slots left out.
func (p *Pool) Concurrency() int {
	if p == nil {
		return 0
	}
	return p.concurrency
}

// ActiveCount returns how many of the Concurrency slots are taken.
func (p *Pool) ActiveCount() int {
	running, _ := p.observedSnapshot()
	return running
}

// Available returns how many of the Concurrency slots are open.
func (p *Pool) Available() int {
	_, idle := p.observedSnapshot()
	return idle
}

// RunningWorkers returns the current number of goroutines executing tasks.
func (p *Pool) RunningWorkers() int64 {
	return int64(p.inner.Stats().Running)
}

// WaitingTasks returns the number of tasks waiting in the queue.
func (p *Pool) WaitingTasks() uint64 {
	return counted(int64(p.inner.Stats().Queued))
}

// SubmittedTasks returns the total number of tasks submitted to the pool, also of those
// dropped because it stopped while their Submit waited.
func (p *Pool) SubmittedTasks() uint64 {
	stats := p.inner.Stats()
	return counted(stats.Accepted + stats.Refused)
}

// CompletedTasks returns the total number of tasks that have finished
// (successfully or with failure).
func (p *Pool) CompletedTasks() uint64 {
	stats := p.inner.Stats()
	return counted(stats.Completed + stats.Failed)
}

// SuccessfulTasks returns the total number of tasks that completed without error.
func (p *Pool) SuccessfulTasks() uint64 {
	return counted(p.inner.Stats().Completed)
}

// FailedTasks returns the total number of tasks that panicked or returned an error.
func (p *Pool) FailedTasks() uint64 {
	return counted(p.inner.Stats().Failed)
}

// DroppedTasks returns the total number of tasks that were dropped because
// the pool was stopped before they could be executed.
func (p *Pool) DroppedTasks() uint64 {
	stats := p.inner.Stats()
	return counted(stats.Dropped + stats.Refused)
}

// counted is a count of the pool, which is never below 0.
func counted(n int64) uint64 { return uint64(max(n, 0)) }

// poolStopGrace is how long a Shutdown whose time is over still waits, so a run that has just
// ended can save its result and is not left to the recovery of its lease.
const poolStopGrace = 500 * time.Millisecond

// Shutdown refuses new work and waits for the tasks in the pool, also those in its queue. If
// ctx ends first, it waits at most poolStopGrace more and returns an error that matches
// ctx.Err(), so a customer call that hangs cannot hold a shutdown. It cancels nothing: the
// tasks go on until the process ends. It can be called more than once.
func (p *Pool) Shutdown(ctx context.Context) error {
	p.stopped.Store(true)
	err := p.inner.Drain(ctx)
	if err == nil || ctx.Err() == nil {
		return err
	}
	grace, stop := context.WithTimeout(context.WithoutCancel(ctx), poolStopGrace)
	defer stop()
	if graceErr := p.inner.Drain(grace); graceErr != nil {
		slog.Warn("pool: tasks still running after shutdown", "error", graceErr)
	}
	return err
}

// submit is Submit with a call made once fn's slot is free, so work claimed from there sees it.
func (p *Pool) submit(ctx context.Context, fn, freed func()) { p.submitTo(ctx, &p.taken, fn, freed) }

func (p *Pool) submitTo(ctx context.Context, taken *atomic.Int64, fn, freed func()) {
	select {
	case <-ctx.Done():
		slog.Warn("pool: work dropped, context canceled before submit")
		return
	default:
	}
	// A stopped pool drops the task and leaves its slot taken, which no claim reads by then.
	taken.Add(1)
	if p.stopped.Load() {
		slog.Warn("pool: work dropped, pool stopped before submit")
		return
	}
	// The task outlives ctx: a claimed run in the queue has to start. A context
	// that already cannot be canceled keeps its values without another wrapper.
	taskCtx := ctx
	if ctx.Done() != nil {
		taskCtx = context.WithoutCancel(ctx)
	}
	p.inner.Go(taskCtx, func(context.Context) (tick.None, error) {
		defer releaseSlot(taken, freed)
		fn()
		return tick.None{}, nil
	})
}

// submitWorkerCall is submit for a run of a worker's queue. It takes a slot of the workers when they have their own.
func (p *Pool) submitWorkerCall(ctx context.Context, fn, freed func()) {
	if !p.hasWorkerCalls() {
		p.submit(ctx, fn, freed)
		return
	}
	p.submitTo(ctx, &p.workerTaken, fn, freed)
}

// hasWorkerCalls reports whether the runs of workers have slots of their own.
func (p *Pool) hasWorkerCalls() bool { return p != nil && p.workerCalls > 0 }

// workerSlots returns the counts of the workers' own slots and records them as pool gauges.
//
//nolint:contextcheck,nolintlint // a pool gauge belongs to no request
func (p *Pool) workerSlots() (running, idle int) {
	running = min(int(p.workerTaken.Load()), p.workerCalls)
	idle = p.workerCalls - running
	recordWorkerPool(context.Background(), dispatchMode(workerDispatchModeGRPC), int64(running), int64(idle))
	return running, idle
}

func releaseSlot(taken *atomic.Int64, freed func()) {
	taken.Add(-1)
	if freed != nil {
		freed()
	}
}

// observedSnapshot returns the slot counts and records them as pool gauges.
//
//nolint:contextcheck,nolintlint // a pool gauge belongs to no request
func (p *Pool) observedSnapshot() (running, idle int) {
	running, idle = p.snapshot()
	recordWorkerPool(context.Background(), dispatchModeHTTP, int64(running), int64(idle))
	return running, idle
}

func (p *Pool) snapshot() (running, idle int) {
	running = int(p.taken.Load())
	if running >= p.concurrency {
		return p.concurrency, 0
	}
	return running, p.concurrency - running
}

// busy reports whether a submitted task has yet to finish.
func (p *Pool) busy() bool {
	stats := p.inner.Stats()
	return stats.Accepted > stats.Completed+stats.Failed+stats.Dropped
}
