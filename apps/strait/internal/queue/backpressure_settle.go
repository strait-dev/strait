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

// txEnd is what the enqueues of one caller transaction share: how it reports its
// end, and the tokens of its own refills that its later enqueues spend.
type txEnd struct {
	register TxEndRegistrar

	mu sync.Mutex
	// spare is what the refills of this transaction took beyond the runs they
	// admitted. Only this transaction's enqueues spend it, because the bucket row
	// is locked by this transaction and the tokens reach the process only if it
	// commits.
	spare  int
	hooked bool
}

func (t *txEnd) takeSpare() bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.spare > 0 {
		t.spare--
		return true
	}
	return false
}

// takeSpareN takes n spare tokens, or none when there are fewer.
func (t *txEnd) takeSpareN(n int) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.spare >= n {
		t.spare -= n
		return true
	}
	return false
}

func (t *txEnd) addSpare(n int) {
	if n <= 0 {
		return
	}
	t.mu.Lock()
	t.spare += n
	t.mu.Unlock()
}

// credit registers once that the spare tokens still unspent go to the process
// lease when the transaction commits. It reports false when the transaction has
// nowhere to keep that, in which case a refill must not take more than it spends.
func (t *txEnd) credit(grant func(n int)) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.hooked {
		return true
	}
	committed := func() {
		t.mu.Lock()
		n := t.spare
		t.spare = 0
		t.mu.Unlock()
		grant(n)
	}
	rolledBack := func() {
		t.mu.Lock()
		t.spare = 0
		t.mu.Unlock()
	}
	if !t.register(committed, rolledBack) {
		return false
	}
	t.hooked = true
	return true
}

// heldLeaseKey carries the refill of one enqueue on a held transaction.
type heldLeaseKey struct{}

// heldLease is what one enqueue on a held transaction took beyond its own run.
// It counts for the transaction only when the enqueue's writes stand.
type heldLease struct {
	end     *txEnd
	granted int
}

// WithTxEnd marks ctx as belonging to a transaction whose end register hears.
// An enqueue on that transaction that needs more tokens takes a lease from the
// bucket, spends it on the later enqueues of the same transaction, and credits
// what is left to the process when the transaction commits, instead of taking
// one token from the bucket row per run. The process does not see these tokens
// before the commit, so no enqueue may wait for them: a request that resumes many
// runs would wait for itself.
func WithTxEnd(ctx context.Context, register TxEndRegistrar) context.Context {
	return context.WithValue(ctx, txEndKey{}, &txEnd{register: register})
}

// leasesOnHeldTx prepares ctx for an enqueue on a transaction the caller owns.
// When the caller reports how its transaction ends (WithTxEnd), the lease the
// enqueue takes is kept for the transaction. Without it the enqueue takes one
// token per run, as the transaction may roll back.
//
// stored reports whether the enqueue's own writes stand: it must be called with
// false when they were rolled back, which keeps nothing of the lease.
func leasesOnHeldTx(ctx context.Context) (txCtx context.Context, stored func(ok bool)) {
	end, ok := ctx.Value(txEndKey{}).(*txEnd)
	if !ok || end == nil || end.register == nil {
		return ctx, func(bool) {}
	}
	if _, nested := ctx.Value(leaseSettlerKey{}).(*leaseSettler); nested {
		return ctx, func(bool) {}
	}
	if _, nested := ctx.Value(heldLeaseKey{}).(*heldLease); nested {
		return ctx, func(bool) {}
	}
	held := &heldLease{end: end}
	return context.WithValue(ctx, heldLeaseKey{}, held), func(ok bool) {
		if ok {
			end.addSpare(held.granted)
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

// consumeForRun reserves one token for a run being enqueued on db. On a
// transaction the caller holds and reports the end of (WithTxEnd) the enqueues
// share the lease the first one takes; on one the enqueue path owns, the lease
// the refill takes is credited at its commit; any other transaction is the
// caller's, and never fills the lease.
func (b *Backpressure) consumeForRun(ctx context.Context, db store.DBTX, projectID string) error {
	if b.admits(projectID, 1, db) && spendAdmitted(ctx, projectID) {
		return nil
	}
	if held, ok := ctx.Value(heldLeaseKey{}).(*heldLease); ok {
		return b.consumeOnHeldTx(ctx, db, projectID, held)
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

// consumeOnHeldTx reserves one token on a transaction the caller holds. A token
// the transaction's own refill left over is spent first, then one of the
// process lease, and only then does the bucket row get a statement: for a whole
// lease, which the transaction spends on its later enqueues. The refill never
// goes through the process's one refill at a time, because it ends only when
// this transaction commits.
func (b *Backpressure) consumeOnHeldTx(ctx context.Context, db store.DBTX, projectID string, held *heldLease) error {
	if !b.admits(projectID, 1, db) {
		return nil
	}
	if held.end.takeSpare() || b.takeLocalLease(projectID) {
		return nil
	}
	if b.cfg.LocalLeaseSize <= 1 || !held.end.credit(func(n int) { b.addLocalLease(projectID, n) }) {
		return b.tryConsumeNOnDB(ctx, db, projectID, 1)
	}
	granted, err := b.consumeLease(ctx, db, projectID)
	if err != nil {
		return err
	}
	held.granted += max(granted-1, 0)
	return nil
}

// takeInHand takes n tokens that left the bucket row already, all from one place, or none.
func (b *Backpressure) takeInHand(ctx context.Context, held *heldLease, projectID string, n int) bool {
	return spendAdmittedN(ctx, projectID, n) ||
		(held != nil && held.end.takeSpareN(n)) ||
		b.takeLocalLeaseN(projectID, n)
}

// consumeForRuns reserves one token for each of n runs enqueued together on db: from the tokens the
// request reserved before its transaction, then from those the transaction's own refill left over, then from the process lease when it holds all n, and only
// then from the bucket row. On a transaction the caller holds and reports the end of (WithTxEnd)
// the statement that goes to the bucket takes a whole lease, so the next enqueues of the
// transaction take no statement. A batch the bucket cannot hold is refused whole.
func (b *Backpressure) consumeForRuns(ctx context.Context, db store.DBTX, projectID string, n int) error {
	if n == 1 {
		return b.consumeForRun(ctx, db, projectID)
	}
	held, _ := ctx.Value(heldLeaseKey{}).(*heldLease)
	if !b.admits(projectID, n, db) || b.takeInHand(ctx, held, projectID, n) {
		return nil
	}
	if held == nil || b.cfg.LocalLeaseSize <= 1 || n > b.localLeaseSize() ||
		!held.end.credit(func(k int) { b.addLocalLease(projectID, k) }) {
		return b.tryConsumeNOnDB(ctx, db, projectID, n)
	}
	granted, err := b.consumeLease(ctx, db, projectID)
	if err != nil {
		return err
	}
	if granted < n {
		// The bucket held less than a lease, so the transaction takes the rest of the batch from it.
		return b.tryConsumeNOnDB(ctx, db, projectID, n-granted)
	}
	held.granted += granted - n
	return nil
}
