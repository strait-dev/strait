package queue

import (
	"context"
	"sync"

	"strait/internal/store"
)

// leaseSettlerKey carries a leaseSettler on the context of a transaction that
// the enqueue path begins and ends itself.
type leaseSettlerKey struct{}

// leaseSettler holds the lease credits of one transaction until it ends.
type leaseSettler struct {
	mu      sync.Mutex
	pending []func(committed bool)
}

// withLeaseSettler marks ctx as belonging to a transaction whose commit the
// caller reports with settle. Every caller defers settle(false) first, so a
// refill that waits for the transaction is always released.
func withLeaseSettler(ctx context.Context) (context.Context, *leaseSettler) {
	s := &leaseSettler{}
	return context.WithValue(ctx, leaseSettlerKey{}, s), s
}

func (s *leaseSettler) add(settle func(committed bool)) {
	s.mu.Lock()
	s.pending = append(s.pending, settle)
	s.mu.Unlock()
}

// settle reports how the transaction ended. The first call decides: a later
// call finds nothing pending.
func (s *leaseSettler) settle(committed bool) {
	s.mu.Lock()
	pending := s.pending
	s.pending = nil
	s.mu.Unlock()
	for _, fn := range pending {
		fn(committed)
	}
}

// consumeForRun reserves one token for a run being enqueued on db. When the
// context belongs to a transaction the enqueue path owns, the lease the refill
// takes is credited at its commit; any other transaction is the caller's, and
// never fills the lease.
func (b *Backpressure) consumeForRun(ctx context.Context, db store.DBTX, projectID string) error {
	settler, ok := ctx.Value(leaseSettlerKey{}).(*leaseSettler)
	if !ok {
		return b.TryConsumeInTx(ctx, db, projectID)
	}
	settle, err := b.TryConsumeInManagedTx(ctx, db, projectID)
	if err != nil {
		return err
	}
	settler.add(settle)
	return nil
}
