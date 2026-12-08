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
				*(dest[0].(*int)) = 90
				*(dest[1].(*int)) = 100
				*(dest[2].(*int)) = 100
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
