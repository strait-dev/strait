//nolint:forcetypeassert // a wrong type in a test double fails the test either way
package queue

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// tokenLedger is a database that grants every consume and records how many
// tokens each statement asked for.
type tokenLedger struct {
	mu    sync.Mutex
	asked []int
}

func (l *tokenLedger) db() *mockDBTX {
	return &mockDBTX{
		queryRowFn: func(_ context.Context, _ string, args ...any) pgx.Row {
			n, _ := args[3].(int)
			l.mu.Lock()
			l.asked = append(l.asked, n)
			l.mu.Unlock()
			return &mockRow{scanFn: func(dest ...any) error {
				*dest[0].(*int) = 90
				*dest[1].(*int) = 100
				*dest[2].(*int) = 100
				return nil
			}}
		},
	}
}

func (l *tokenLedger) statements() []int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]int(nil), l.asked...)
}

func leasedBackpressure(db *mockDBTX) *Backpressure {
	return NewBackpressure(db, BackpressureConfig{
		DefaultMaxTokens:    100,
		DefaultRefillPerSec: 100,
		LocalLeaseSize:      10,
	}, true)
}

//nolint:unparam // the call sites name the project they read
func (b *Backpressure) leasedTokens(projectID string) int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.localLeases[projectID]
}

func TestDUR320_ATransactionThatRollsBackNeverFillsTheLocalLease(t *testing.T) {
	t.Parallel()

	t.Run("DUR-320 a token taken in a caller transaction is one token and leaves the lease empty", func(t *testing.T) {
		t.Parallel()
		ledger := &tokenLedger{}
		b := leasedBackpressure(ledger.db())
		tx := ledger.db()

		require.NoError(t, b.TryConsumeInTx(context.Background(), tx, "proj"))

		assert.Zero(t, b.leasedTokens("proj"), "the caller's transaction may roll back")
		require.NoError(t, b.TryConsumeInTx(context.Background(), tx, "proj"))
		assert.Equal(t, []int{1, 1}, ledger.statements(), "each admission in a caller transaction asks for exactly one token")
	})

	t.Run("DUR-320 a caller transaction spends a lease the pool path filled", func(t *testing.T) {
		t.Parallel()
		ledger := &tokenLedger{}
		b := leasedBackpressure(ledger.db())
		require.NoError(t, b.TryConsume(context.Background(), "proj"))
		require.Equal(t, 9, b.leasedTokens("proj"))
		before := len(ledger.statements())

		require.NoError(t, b.TryConsumeInTx(context.Background(), ledger.db(), "proj"))

		assert.Equal(t, 8, b.leasedTokens("proj"))
		assert.Len(t, ledger.statements(), before, "a leased token needs no statement")
	})

	t.Run("DUR-320 a managed transaction credits the lease only when it commits", func(t *testing.T) {
		t.Parallel()
		ledger := &tokenLedger{}
		b := leasedBackpressure(ledger.db())

		settle, err := b.TryConsumeInManagedTx(context.Background(), ledger.db(), "proj")
		require.NoError(t, err)
		assert.Equal(t, []int{10}, ledger.statements(), "the leader takes a whole lease from the bucket")
		assert.Zero(t, b.leasedTokens("proj"), "nothing is credited before the commit")

		settle(true)
		assert.Equal(t, 9, b.leasedTokens("proj"))
	})

	t.Run("DUR-320 a managed transaction that rolls back credits nothing", func(t *testing.T) {
		t.Parallel()
		ledger := &tokenLedger{}
		b := leasedBackpressure(ledger.db())

		settle, err := b.TryConsumeInManagedTx(context.Background(), ledger.db(), "proj")
		require.NoError(t, err)
		settle(false)
		settle(true)

		assert.Zero(t, b.leasedTokens("proj"), "tokens the bucket got back are not also in memory")
		b.mu.Lock()
		_, inFlight := b.leaseRefills["proj"]
		b.mu.Unlock()
		assert.False(t, inFlight, "the refill ends, so the next caller refills for itself")
	})

	t.Run("DUR-320 a waiter behind a managed transaction takes its lease only after the commit", func(t *testing.T) {
		t.Parallel()
		ledger := &tokenLedger{}
		b := leasedBackpressure(ledger.db())
		settle, err := b.TryConsumeInManagedTx(context.Background(), ledger.db(), "proj")
		require.NoError(t, err)

		var admitted atomic.Bool
		done := make(chan error, 1)
		go func() {
			err := b.TryConsume(context.Background(), "proj")
			admitted.Store(true)
			done <- err
		}()
		time.Sleep(50 * time.Millisecond)
		assert.False(t, admitted.Load(), "no token is spendable before the leader's transaction ends")

		settle(true)
		select {
		case err := <-done:
			require.NoError(t, err)
		case <-time.After(5 * time.Second):
			t.Fatal("the waiter never saw the committed lease")
		}
		assert.Equal(t, []int{10}, ledger.statements(), "the waiter spent a leased token and asked the bucket for nothing")
	})
}

// txEnds stands for the owner of a caller transaction: it keeps what an enqueue registers and
// reports the end of the transaction.
type txEnds struct {
	mu       sync.Mutex
	commits  []func()
	rollback []func()
}

func (e *txEnds) register(afterCommit, afterRollback func()) bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.commits = append(e.commits, afterCommit)
	e.rollback = append(e.rollback, afterRollback)
	return true
}

func (e *txEnds) commit() {
	for _, fn := range e.commits {
		fn()
	}
}

func (e *txEnds) rollBack() {
	for _, fn := range e.rollback {
		fn()
	}
}

func TestDUR320_AnEnqueueOnAHeldTransactionKeepsTheLeaseWhenItCommits(t *testing.T) {
	t.Parallel()

	t.Run("DUR-320 a lease taken on a held transaction is credited at its commit", func(t *testing.T) {
		t.Parallel()
		ledger := &tokenLedger{}
		b := leasedBackpressure(ledger.db())
		ends := &txEnds{}
		ctx, stored := leasesOnHeldTx(WithTxEnd(context.Background(), ends.register))

		require.NoError(t, b.consumeForRun(ctx, ledger.db(), "proj"))
		stored(true)
		assert.Zero(t, b.leasedTokens("proj"), "the transaction has not committed")

		ends.commit()
		assert.Equal(t, 9, b.leasedTokens("proj"))
		require.NoError(t, b.consumeForRun(context.Background(), ledger.db(), "proj"))
		assert.Equal(t, []int{10}, ledger.statements(), "the next run spends the lease and asks the bucket for nothing")
	})

	t.Run("DUR-336 the enqueues of one held transaction spend the lease its first one took and wait for nothing", func(t *testing.T) {
		t.Parallel()
		ledger := &tokenLedger{}
		b := leasedBackpressure(ledger.db())
		ends := &txEnds{}
		request := WithTxEnd(context.Background(), ends.register)
		budget, cancel := context.WithTimeout(request, 5*time.Second)
		defer cancel()

		for range 3 {
			ctx, stored := leasesOnHeldTx(budget)
			require.NoError(t, b.consumeForRun(ctx, ledger.db(), "proj"), "the lease is credited at the commit, which the request has not reached")
			stored(true)
		}

		assert.Equal(t, []int{10}, ledger.statements(), "one lease for three runs")
		assert.Zero(t, b.leasedTokens("proj"), "the process sees none of it before the commit")
		ends.commit()
		assert.Equal(t, 7, b.leasedTokens("proj"), "the seven tokens the request did not spend are credited once, at the commit")
	})

	t.Run("DUR-336 a request that needs more than one lease takes the next one", func(t *testing.T) {
		t.Parallel()
		ledger := &tokenLedger{}
		b := leasedBackpressure(ledger.db())
		ends := &txEnds{}
		request := WithTxEnd(context.Background(), ends.register)

		for range 25 {
			ctx, stored := leasesOnHeldTx(request)
			require.NoError(t, b.consumeForRun(ctx, ledger.db(), "proj"))
			stored(true)
		}

		assert.Equal(t, []int{10, 10, 10}, ledger.statements(), "twenty five runs took three leases, not twenty five tokens")
		ends.commit()
		assert.Equal(t, 5, b.leasedTokens("proj"))
	})

	t.Run("DUR-320 a held transaction that rolls back credits nothing", func(t *testing.T) {
		t.Parallel()
		ledger := &tokenLedger{}
		b := leasedBackpressure(ledger.db())
		ends := &txEnds{}
		ctx, stored := leasesOnHeldTx(WithTxEnd(context.Background(), ends.register))

		require.NoError(t, b.consumeForRun(ctx, ledger.db(), "proj"))
		stored(true)
		ends.rollBack()
		ends.commit()

		assert.Zero(t, b.leasedTokens("proj"), "the bucket got the tokens back, so memory keeps none")
	})

	t.Run("DUR-320 an enqueue the savepoint rolled back credits nothing even if the transaction commits", func(t *testing.T) {
		t.Parallel()
		ledger := &tokenLedger{}
		b := leasedBackpressure(ledger.db())
		ends := &txEnds{}
		ctx, stored := leasesOnHeldTx(WithTxEnd(context.Background(), ends.register))

		require.NoError(t, b.consumeForRun(ctx, ledger.db(), "proj"))
		stored(false)
		ends.commit()

		assert.Zero(t, b.leasedTokens("proj"))
		b.mu.Lock()
		_, inFlight := b.leaseRefills["proj"]
		b.mu.Unlock()
		assert.False(t, inFlight, "the refill ends at once, so a waiting trigger refills for itself")
	})

	t.Run("DUR-320 a transaction that cannot report its end takes one token per run", func(t *testing.T) {
		t.Parallel()
		ledger := &tokenLedger{}
		b := leasedBackpressure(ledger.db())
		ctx, stored := leasesOnHeldTx(context.Background())

		require.NoError(t, b.consumeForRun(ctx, ledger.db(), "proj"))
		require.NoError(t, b.consumeForRun(ctx, ledger.db(), "proj"))
		stored(true)

		assert.Equal(t, []int{1, 1}, ledger.statements())
		assert.Zero(t, b.leasedTokens("proj"))
	})
}

// PrepareLease fills the lease in one statement of its own, so that the transaction that begins
// next spends tokens from memory and does not lock the bucket row until its commit.
func TestBackpressure_PrepareLease(t *testing.T) {
	t.Parallel()

	t.Run("a lease below the wanted tokens is topped up with a whole lease and every token is credited", func(t *testing.T) {
		t.Parallel()
		ledger := &tokenLedger{}
		b := leasedBackpressure(ledger.db())

		b.PrepareLease(context.Background(), "proj", 4)

		assert.Equal(t, []int{10}, ledger.statements())
		assert.Equal(t, 10, b.leasedTokens("proj"), "the caller spends none, so the whole lease is in memory")
	})

	t.Run("a lease that holds the wanted tokens asks the bucket for nothing", func(t *testing.T) {
		t.Parallel()
		ledger := &tokenLedger{}
		b := leasedBackpressure(ledger.db())
		b.addLocalLease("proj", 6)

		b.PrepareLease(context.Background(), "proj", 4)

		assert.Empty(t, ledger.statements())
		assert.Equal(t, 6, b.leasedTokens("proj"))
	})

	t.Run("callers that arrive while a refill runs wait for it and take no lease of their own", func(t *testing.T) {
		t.Parallel()
		var asked atomic.Int32
		release := make(chan struct{})
		entered := make(chan struct{}, 1)
		b := leasedBackpressure(&mockDBTX{
			queryRowFn: func(_ context.Context, _ string, _ ...any) pgx.Row {
				asked.Add(1)
				entered <- struct{}{}
				<-release
				return &mockRow{scanFn: func(dest ...any) error {
					*dest[0].(*int) = 90
					*dest[1].(*int) = 100
					*dest[2].(*int) = 100
					return nil
				}}
			},
		})

		var wg sync.WaitGroup
		for range 6 {
			wg.Go(func() { b.PrepareLease(context.Background(), "proj", 4) })
		}
		<-entered
		time.Sleep(50 * time.Millisecond)
		close(release)
		wg.Wait()

		assert.EqualValues(t, 1, asked.Load(), "one refill serves every caller")
		assert.Equal(t, 10, b.leasedTokens("proj"))
	})

	t.Run("a bucket that refuses leaves the lease empty and does not fail the caller", func(t *testing.T) {
		t.Parallel()
		b := leasedBackpressure(&mockDBTX{
			queryRowFn: func(_ context.Context, _ string, _ ...any) pgx.Row {
				return &mockRow{scanFn: func(...any) error { return pgx.ErrNoRows }}
			},
		})

		b.PrepareLease(context.Background(), "proj", 4)

		assert.Zero(t, b.leasedTokens("proj"))
		b.mu.Lock()
		_, inFlight := b.leaseRefills["proj"]
		b.mu.Unlock()
		assert.False(t, inFlight, "a refused refill ends, so the next caller refills for itself")
	})

	t.Run("a controller that does not limit, or none, does nothing", func(t *testing.T) {
		t.Parallel()
		ledger := &tokenLedger{}
		off := NewBackpressure(ledger.db(), BackpressureConfig{LocalLeaseSize: 10}, false)
		off.PrepareLease(context.Background(), "proj", 4)
		(*Backpressure)(nil).PrepareLease(context.Background(), "proj", 4)

		assert.Empty(t, ledger.statements())
	})
}

// The runs a transition creates together, as the two steps a root makes ready, are admitted with
// the lease like the runs it creates one at a time: a batch on a held transaction takes no token
// from the bucket row while the lease holds the whole batch.
func TestBackpressure_ConsumeForRuns(t *testing.T) {
	t.Parallel()

	t.Run("a batch the process lease holds asks the bucket for nothing", func(t *testing.T) {
		t.Parallel()
		ledger := &tokenLedger{}
		b := leasedBackpressure(ledger.db())
		b.addLocalLease("proj", 5)

		require.NoError(t, b.consumeForRuns(context.Background(), ledger.db(), "proj", 3))

		assert.Empty(t, ledger.statements())
		assert.Equal(t, 2, b.leasedTokens("proj"))
	})

	t.Run("a batch the lease holds only part of is not split: the bucket takes all of it and the lease stays", func(t *testing.T) {
		t.Parallel()
		ledger := &tokenLedger{}
		b := leasedBackpressure(ledger.db())
		b.addLocalLease("proj", 2)

		require.NoError(t, b.consumeForRuns(context.Background(), ledger.db(), "proj", 3))

		assert.Equal(t, []int{3}, ledger.statements())
		assert.Equal(t, 2, b.leasedTokens("proj"))
	})

	t.Run("a held transaction takes a whole lease once, spends the batch from it and credits the rest at its commit", func(t *testing.T) {
		t.Parallel()
		ledger := &tokenLedger{}
		b := leasedBackpressure(ledger.db())
		ends := &txEnds{}
		request := WithTxEnd(context.Background(), ends.register)

		for _, n := range []int{3, 2} {
			ctx, stored := leasesOnHeldTx(request)
			require.NoError(t, b.consumeForRuns(ctx, ledger.db(), "proj", n))
			stored(true)
		}

		assert.Equal(t, []int{10}, ledger.statements(), "two batches took one lease")
		assert.Zero(t, b.leasedTokens("proj"), "the process sees none of it before the commit")
		ends.commit()
		assert.Equal(t, 5, b.leasedTokens("proj"))
	})

	t.Run("a held transaction that rolls back credits nothing", func(t *testing.T) {
		t.Parallel()
		ledger := &tokenLedger{}
		b := leasedBackpressure(ledger.db())
		ends := &txEnds{}
		ctx, stored := leasesOnHeldTx(WithTxEnd(context.Background(), ends.register))

		require.NoError(t, b.consumeForRuns(ctx, ledger.db(), "proj", 3))
		stored(true)
		ends.rollBack()
		ends.commit()

		assert.Zero(t, b.leasedTokens("proj"))
	})

	t.Run("a batch larger than a lease takes its own tokens from the bucket in one statement", func(t *testing.T) {
		t.Parallel()
		ledger := &tokenLedger{}
		b := leasedBackpressure(ledger.db())
		ends := &txEnds{}
		ctx, stored := leasesOnHeldTx(WithTxEnd(context.Background(), ends.register))

		require.NoError(t, b.consumeForRuns(ctx, ledger.db(), "proj", 25))
		stored(true)
		ends.commit()

		assert.Equal(t, []int{25}, ledger.statements())
		assert.Zero(t, b.leasedTokens("proj"))
	})

	t.Run("a bucket that cannot hold the batch refuses it whole", func(t *testing.T) {
		t.Parallel()
		b := leasedBackpressure(&mockDBTX{
			queryRowFn: func(_ context.Context, _ string, _ ...any) pgx.Row {
				return &mockRow{scanFn: func(...any) error { return pgx.ErrNoRows }}
			},
		})
		ends := &txEnds{}
		ctx, stored := leasesOnHeldTx(WithTxEnd(context.Background(), ends.register))

		err := b.consumeForRuns(ctx, &mockDBTX{queryRowFn: func(_ context.Context, _ string, _ ...any) pgx.Row {
			return &mockRow{scanFn: func(...any) error { return pgx.ErrNoRows }}
		}}, "proj", 3)
		stored(false)

		require.ErrorIs(t, err, ErrEnqueueThrottled)
		ends.commit()
		assert.Zero(t, b.leasedTokens("proj"))
	})
}
