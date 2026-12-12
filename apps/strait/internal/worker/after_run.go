package worker

import (
	"sync"

	"github.com/alitto/pond/v2"

	"strait/internal/telemetry"
)

// afterRunLimit is how many workflow callbacks, and how many cost records, run
// at once. Each holds a connection of the dispatch pool while it writes, and
// that pool, 11 connections of the default DB_MAX_CONNS, also serves the claims,
// the heartbeats and the completions. Four of each leave those their share
// when a burst of runs ends together.
const afterRunLimit = 4

// afterRunWork runs what follows a finished run, off its completion path: at
// most afterRunLimit at once, and the rest in a queue. The zero value is ready
// to use.
//
// Nothing given to Go is dropped. The queue has no bound, so Go never blocks,
// and work that finishes another run can add to the group it runs in. The pool
// is never stopped, because a stopped pool refuses work and a worker's result
// can finish a run during the shutdown; its goroutines end when the queue is
// empty.
type afterRunWork struct {
	start   sync.Once
	pool    pond.Pool
	pending sync.WaitGroup
}

// Go queues fn. A panic in it is logged under task, with the stack, and ends
// nothing else.
func (w *afterRunWork) Go(task string, fn func()) {
	w.start.Do(func() { w.pool = pond.NewPool(afterRunLimit) })
	w.pending.Add(1)
	run := func() {
		defer w.pending.Done()
		telemetry.RunRecovered(task, fn)
	}
	if err := w.pool.Go(run); err != nil {
		run() // Only a stopped pool refuses work, and this one is never stopped.
	}
}

// Wait returns once everything given to Go has run.
func (w *afterRunWork) Wait() { w.pending.Wait() }
