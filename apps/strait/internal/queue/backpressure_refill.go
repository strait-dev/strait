package queue

import (
	"context"
	"log/slog"
	"runtime/debug"
	"time"

	"github.com/leonardomso/tick"

	"strait/internal/store"
)

const (
	// refillWorkers bounds the statements the background refills have open at once, and so the
	// connections they take from the pool.
	refillWorkers = 4
	// refillQueueSize bounds the projects that wait for a worker. A project that finds the queue
	// full refills in its next enqueue, as it does when nothing runs in the background.
	refillQueueSize = 1024
	// refillTimeout bounds one background refill. Requests that find the lease empty meanwhile
	// wait for it, as they wait for a refill another request leads.
	refillTimeout = 250 * time.Millisecond
)

// RunRefills refills the process leases ahead of the enqueues that spend them, until ctx ends.
// While it runs, an enqueue that leaves a lease at its low-water mark asks for a refill and goes
// on; without it the enqueue that finds the lease empty waits for the bucket.
//
// The bucket row stays the authority: a refill takes its tokens there first, in a statement of its
// own, and only what it got reaches the lease. A refill takes a whole lease or nothing. A project
// whose bucket has no whole lease to give gets no more background refills until one of its own
// enqueues is given a lease again, so a throttled project costs no extra statements.
func (b *Backpressure) RunRefills(ctx context.Context) error {
	if b == nil || !b.enabled || b.db == nil || b.cfg.LocalLeaseSize <= 1 {
		return nil
	}
	b.mu.Lock()
	b.refilling = true
	b.mu.Unlock()
	defer b.stopRefilling()

	// The end of ctx is the normal stop, also before a worker has started, so it is no
	// failure of the workers.
	return tick.ForEachIndex(context.WithoutCancel(ctx), refillWorkers, "backpressure-refill", refillWorkers,
		func(context.Context, int) error {
			for {
				select {
				case <-ctx.Done():
					return nil
				case projectID := <-b.refillQueue:
					b.refillAhead(ctx, projectID)
				}
			}
		})
}

// stopRefilling forgets the refills asked for, so that the enqueues lead theirs again.
func (b *Backpressure) stopRefilling() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.refilling = false
	clear(b.refillsAsked)
	for {
		select {
		case <-b.refillQueue:
		default:
			return
		}
	}
}

// refillAhead takes one lease from the bucket for a project whose lease runs low.
func (b *Backpressure) refillAhead(ctx context.Context, projectID string) {
	b.mu.Lock()
	if b.leaseRefills[projectID] != nil || b.localLeases[projectID] > b.lowWater() {
		// Someone else refills, or did.
		delete(b.refillsAsked, projectID)
		b.mu.Unlock()
		return
	}
	refill := &leaseRefill{done: make(chan struct{})}
	b.leaseRefills[projectID] = refill
	b.mu.Unlock()

	credit := 0
	// The waiters never get the error of this refill: the bucket may still hold less than a lease,
	// and a waiter that finds no token asks the bucket itself.
	defer func() {
		// telemetry imports this package, so the pass recovers its own panic.
		if r := recover(); r != nil {
			slog.Error("background task panicked",
				"task", "backpressure_refill", "panic", r, "stack", string(debug.Stack()))
		}
		b.endLeaseRefill(projectID, refill, credit, nil)
	}()
	refillCtx, cancel := context.WithTimeout(store.ProjectScopedContext(ctx, projectID), refillTimeout)
	defer cancel()
	if err := b.tryConsumeNOnDB(refillCtx, b.db, projectID, b.localLeaseSize()); err == nil {
		credit = b.localLeaseSize()
	}
}

// lowWater is how many tokens a lease has left when its next refill is asked for: half a lease,
// and less when the process would hold more than maxPreparedLease with the refill.
func (b *Backpressure) lowWater() int {
	size := b.localLeaseSize()
	return max(min(size/2, b.maxPreparedLease()-size), 0)
}

// leaseSpentLocked asks for a refill when the tokens just taken left the lease at its low-water
// mark. The caller holds b.mu.
func (b *Backpressure) leaseSpentLocked(projectID string) {
	if !b.refilling || b.localLeases[projectID] > b.lowWater() || b.leaseRefills[projectID] != nil {
		return
	}
	if _, asked := b.refillsAsked[projectID]; asked {
		return
	}
	select {
	case b.refillQueue <- projectID:
		b.refillsAsked[projectID] = struct{}{}
	default:
	}
}

// creditLocked adds tokens the bucket gave to the lease, and lets the project ask for background
// refills again. The caller holds b.mu.
func (b *Backpressure) creditLocked(projectID string, n int) {
	if n <= 0 {
		return
	}
	b.localLeases[projectID] += n
	delete(b.refillsAsked, projectID)
}
