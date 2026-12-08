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

// TxEndRegistrar lets a caller that owns a transaction hear how it ended. It
// registers one function to run after the commit and one after the rollback,
// and reports false when the transaction has nowhere to keep them. Exactly one
// of the two runs, once, whichever way the transaction ends.
type TxEndRegistrar func(afterCommit, afterRollback func()) bool

type txEndKey struct{}

// WithTxEnd marks ctx as belonging to a transaction whose end register hears.
// An enqueue on that transaction keeps the lease its refill takes, credited when
// the transaction commits, instead of taking one token from the bucket row per
// run.
func WithTxEnd(ctx context.Context, register TxEndRegistrar) context.Context {
	return context.WithValue(ctx, txEndKey{}, register)
}

// leasesOnHeldTx prepares ctx for an enqueue on a transaction the caller owns.
// When the caller reports how its transaction ends (WithTxEnd), the lease the
// enqueue's refill takes is credited at the commit of that transaction. Without
// it the enqueue takes one token per run, as the transaction may roll back.
//
// stored reports whether the enqueue's own writes stand: it must be called with
// false when they were rolled back, which credits nothing.
func leasesOnHeldTx(ctx context.Context) (txCtx context.Context, stored func(ok bool)) {
	register, ok := ctx.Value(txEndKey{}).(TxEndRegistrar)
	if !ok || register == nil {
		return ctx, func(bool) {}
	}
	if _, nested := ctx.Value(leaseSettlerKey{}).(*leaseSettler); nested {
		return ctx, func(bool) {}
	}
	txCtx, settler := withLeaseSettler(ctx)
	return txCtx, func(ok bool) {
		if !ok || !register(func() { settler.settle(true) }, func() { settler.settle(false) }) {
			settler.settle(false)
		}
	}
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
	if b.admits(projectID, 1, db) && spendAdmitted(ctx, projectID) {
		return nil
	}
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
