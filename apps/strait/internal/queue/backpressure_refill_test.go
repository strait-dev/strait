package queue

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/testutil/tasks"
)

// startRefills runs the background refills of b for the test, and returns what stops them.
func startRefills(t *testing.T, b *Backpressure) (stop func()) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	loop := tasks.New(t)
	loop.Go(func() { assert.NoError(t, b.RunRefills(ctx)) })
	stop = sync.OnceFunc(func() {
		cancel()
		loop.Wait()
	})
	t.Cleanup(stop)
	require.Eventually(t, func() bool {
		b.mu.Lock()
		defer b.mu.Unlock()
		return b.refilling
	}, 5*time.Second, time.Millisecond)
	return stop
}

func grantedRow(granted bool) pgx.Row {
	return &mockRow{scanFn: func(dest ...any) error {
		if !granted {
			return pgx.ErrNoRows
		}
		*dest[0].(*int), *dest[1].(*int), *dest[2].(*int) = 1, 1000, 100
		return nil
	}}
}

func TestBackpressure_RefillsAheadOfTheEnqueues(t *testing.T) {
	t.Parallel()
	cfg := BackpressureConfig{DefaultMaxTokens: 1000, DefaultRefillPerSec: 100, LocalLeaseSize: 10}

	t.Run("RUNS-436 enqueues go on while the lease is refilled", func(t *testing.T) {
		t.Parallel()
		asked, answer := make(chan int, 8), make(chan struct{}, 8)
		b := NewBackpressure(&mockDBTX{queryRowFn: func(_ context.Context, _ string, args ...any) pgx.Row {
			n, _ := args[3].(int)
			asked <- n
			<-answer
			return grantedRow(true)
		}}, cfg, true)
		startRefills(t, b)

		answer <- struct{}{}
		require.NoError(t, b.TryConsume(context.Background(), "proj"), "the first enqueue takes the lease itself")
		require.Equal(t, 10, <-asked)

		// The bucket does not answer, so any enqueue that asked it would not return.
		for i := range 9 {
			require.NoError(t, b.TryConsume(context.Background(), "proj"), "enqueue %d spends the lease", i)
		}
		require.Equal(t, 10, <-asked, "the refill takes one whole lease")
		require.Empty(t, asked, "one refill for the project at a time")
		require.Zero(t, b.leasedTokens("proj"), "nothing is credited before the bucket gave it")

		answer <- struct{}{}
		require.Eventually(t, func() bool { return b.leasedTokens("proj") == 10 }, 5*time.Second, time.Millisecond)
	})

	t.Run("RUNS-437 a bucket with no whole lease gets at most one background statement for each lease before", func(t *testing.T) {
		t.Parallel()
		var mu sync.Mutex
		statements, left := map[int]int{}, 25
		b := NewBackpressure(&mockDBTX{queryRowFn: func(_ context.Context, _ string, args ...any) pgx.Row {
			n, _ := args[3].(int)
			mu.Lock()
			defer mu.Unlock()
			statements[n]++
			if n > left {
				return grantedRow(false)
			}
			left -= n
			return grantedRow(true)
		}}, cfg, true)
		startRefills(t, b)

		admitted := 0
		for range 60 {
			if b.TryConsume(context.Background(), "proj") == nil {
				admitted++
			}
		}

		assert.Equal(t, 25, admitted, "every token of the bucket is spent once")
		mu.Lock()
		defer mu.Unlock()
		assert.Zero(t, left)
		// The two leases, the refused background refills, and what the enqueues ask themselves: a
		// lease first and then one token, for the 5 admitted and the 35 refused. Each lease asks for
		// one background refill. The first one is refused too when the enqueues spend the first lease
		// and take the second themselves before a worker runs.
		assert.LessOrEqual(t, statements[10], 2+2+40)
		assert.Equal(t, 40, statements[1])
	})

	t.Run("RUNS-438 stopped refills leave the enqueues to refill for themselves", func(t *testing.T) {
		t.Parallel()
		ledger := &tokenLedger{}
		b := NewBackpressure(ledger.db(), cfg, true)
		startRefills(t, b)()

		for range 11 {
			require.NoError(t, b.TryConsume(context.Background(), "proj"))
		}
		assert.Equal(t, []int{10, 10}, ledger.statements(), "the eleventh enqueue takes the second lease")
		assert.Empty(t, b.refillQueue, "nothing waits for a worker that is gone")
	})

	t.Run("RUNS-438 refills that are stopped before they start end without an error", func(t *testing.T) {
		t.Parallel()
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		assert.NoError(t, NewBackpressure(&mockDBTX{}, cfg, true).RunRefills(ctx))
	})

	t.Run("RUNS-438 a refill that panics costs no worker", func(t *testing.T) {
		t.Parallel()
		// More panics than there are workers, and then a refill that works.
		const panics = 2 * refillWorkers
		var asked atomic.Int64
		b := NewBackpressure(&mockDBTX{queryRowFn: func(context.Context, string, ...any) pgx.Row {
			if asked.Add(1) <= panics {
				panic("bucket is broken")
			}
			return grantedRow(true)
		}}, cfg, true)
		startRefills(t, b)

		for i := range panics + 1 {
			b.refillQueue <- "proj"
			require.Eventually(t, func() bool { return asked.Load() > int64(i) }, 5*time.Second, time.Millisecond)
			require.Eventually(t, func() bool {
				b.mu.Lock()
				defer b.mu.Unlock()
				return b.leaseRefills["proj"] == nil
			}, 5*time.Second, time.Millisecond, "a refill that panicked is over")
		}

		assert.Equal(t, 10, b.leasedTokens("proj"))
	})

	t.Run("RUNS-439 a process never holds more than its share of the bucket ahead of time", func(t *testing.T) {
		t.Parallel()
		for _, c := range []struct{ bucket, lease, low int }{
			{bucket: 1000, lease: 32, low: 16},
			{bucket: 320, lease: 32, low: 8},
			{bucket: 100, lease: 32, low: 0},
			{bucket: 5, lease: 32, low: 0},
		} {
			b := NewBackpressure(&mockDBTX{}, BackpressureConfig{DefaultMaxTokens: c.bucket, DefaultRefillPerSec: 1, LocalLeaseSize: c.lease}, true)
			assert.Equal(t, c.low, b.lowWater(), "bucket of %d", c.bucket)
			assert.LessOrEqual(t, b.lowWater()+b.localLeaseSize(), b.maxPreparedLease())
		}
	})
}

func TestEnqueueReservation(t *testing.T) {
	t.Parallel()
	newQueue := func(db *mockDBTX) (*PgQueQueue, *Backpressure) {
		b := leasedBackpressure(db)
		return &PgQueQueue{db: db, runWriter: NewPostgresRunWriter(db, WithBackpressureController(b))}, b
	}
	returned := func(db *mockDBTX) *[]int {
		var given []int
		db.execFn = func(_ context.Context, _ string, args ...any) (tag pgconn.CommandTag, err error) {
			n, _ := args[1].(int)
			given = append(given, n)
			return tag, nil
		}
		return &given
	}

	t.Run("RUNS-440 a batch spends the reservation and the rest goes back once", func(t *testing.T) {
		t.Parallel()
		ledger := &tokenLedger{}
		db := ledger.db()
		given := returned(db)
		q, b := newQueue(db)

		reservation := q.ReserveEnqueues(context.Background(), "proj", 50)
		require.NotNil(t, reservation)
		ctx := reservation.Context(context.Background())
		require.NoError(t, b.consumeForRuns(ctx, db, "proj", 30))
		reservation.Release(context.Background(), false)
		reservation.Release(context.Background(), true)

		assert.Equal(t, []int{50}, ledger.statements(), "the transaction asks the bucket for nothing")
		assert.Equal(t, []int{20}, *given, "a token is given back once")
		require.NoError(t, b.consumeForRuns(ctx, db, "proj", 12))
		assert.Equal(t, []int{50, 12}, ledger.statements(), "a released reservation pays for nothing")
	})

	t.Run("RUNS-440 a rollback gives the spent tokens back, an unknown commit does not", func(t *testing.T) {
		t.Parallel()
		ledger := &tokenLedger{}
		db := ledger.db()
		given := returned(db)
		q, b := newQueue(db)

		for _, rolledBack := range []bool{true, false} {
			reservation := q.ReserveEnqueues(context.Background(), "proj", 50)
			require.NoError(t, b.consumeForRuns(reservation.Context(context.Background()), db, "proj", 50))
			reservation.Release(context.Background(), rolledBack)
		}

		assert.Equal(t, []int{50}, *given)
	})

	t.Run("RUNS-440 a bucket without enough tokens reserves nothing and refuses nothing", func(t *testing.T) {
		t.Parallel()
		db := &mockDBTX{queryRowFn: func(context.Context, string, ...any) pgx.Row { return grantedRow(false) }}
		given := returned(db)
		q, _ := newQueue(db)

		reservation := q.ReserveEnqueues(context.Background(), "proj", 50)
		assert.Nil(t, reservation)
		assert.Equal(t, context.Background(), reservation.Context(context.Background()))
		reservation.Release(context.Background(), true)
		assert.Empty(t, *given)
	})
}
