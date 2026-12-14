package worker

import (
	"context"
	"sync"

	"github.com/leonardomso/tick"
	"github.com/leonardomso/tick/pool"

	"strait/internal/telemetry"
)

// afterRunLimit is how many workflow callbacks, and how many cost records, run
// at once. Each holds a connection of the dispatch pool while it writes, and
// that pool, 10 connections of the default DB_MAX_CONNS, also serves the claims,
// the heartbeats and the completions. Four of each leave those their share
// when a burst of runs ends together.
const afterRunLimit = 4

// afterRunQueueLimit is how many callbacks or cost records can wait behind the
// workers. A database stall must not turn a burst of finished runs into
// unbounded memory: once the queue is full, Go refuses new work and the caller
// logs it so the overflow is visible.
const afterRunQueueLimit = 64 * afterRunLimit

// afterRunWork runs what follows a finished run, off its completion path: at
// most afterRunLimit at once, and the rest in a bounded queue. The zero value
// is ready to use.
//
// Go never blocks, so work that finishes another run can add to the group it
// runs in. The pool is never drained, because a drained pool refuses work and a
// worker's result can finish a run during the shutdown: the owner waits with
// Wait, and the goroutines end a moment after the queue is empty.
type afterRunWork struct {
	mu      sync.Mutex
	pool    *pool.Pool
	pending int           // accepted and not yet done
	idle    chan struct{} // closed when pending gets to 0; nil while nobody waits
}

// Go queues fn, also when ctx has ended: only its values are used. A panic in fn
// is logged under task, with the stack, and ends nothing else. It reports false
// when the queue is full and fn was not accepted.
func (w *afterRunWork) Go(ctx context.Context, task string, fn func()) bool {
	w.mu.Lock()
	if w.pool == nil {
		w.pool = pool.New("after run", pool.Policy{Workers: afterRunLimit, Queue: afterRunQueueLimit})
	}
	w.pending++
	taskPool := w.pool
	w.mu.Unlock()

	_, err := taskPool.TryGo(context.WithoutCancel(ctx), func(context.Context) (tick.None, error) {
		defer w.done()
		telemetry.RunRecovered(task, fn)
		return tick.None{}, nil
	})
	if err != nil {
		w.mu.Lock()
		w.pending--
		if w.pending == 0 && w.idle != nil {
			close(w.idle)
			w.idle = nil
		}
		w.mu.Unlock()
		return false
	}
	return true
}

// Wait returns nil once everything given to Go has run, or the error of ctx if
// that ends first. The work then goes on.
func (w *afterRunWork) Wait(ctx context.Context) error {
	w.mu.Lock()
	if w.pending == 0 {
		w.mu.Unlock()
		return nil
	}
	if w.idle == nil {
		w.idle = make(chan struct{})
	}
	idle := w.idle
	w.mu.Unlock()

	select {
	case <-idle:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (w *afterRunWork) done() {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.pending--
	if w.pending == 0 && w.idle != nil {
		close(w.idle)
		w.idle = nil
	}
}
