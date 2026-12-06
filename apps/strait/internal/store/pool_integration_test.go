//go:build integration

package store_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"strait/internal/store"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// newTimeoutPool opens a pool whose sessions carry the given Postgres timeouts
// in milliseconds, the way the server's pool does through NewPoolConfig.
func newTimeoutPool(t *testing.T, maxConns int32, params map[string]string) *pgxpool.Pool {
	t.Helper()
	cfg, err := pgxpool.ParseConfig(testDB.ConnStr)
	require.NoError(t, err)
	cfg.MaxConns = maxConns
	cfg.MinConns = 0
	for k, v := range params {
		cfg.ConnConfig.RuntimeParams[k] = v
	}
	pool, err := pgxpool.NewWithConfig(context.Background(), cfg)
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	return pool
}

func TestDB040PoolExhaustedByLongTransactions(t *testing.T) {
	t.Run("DB-040 new work waits, then fails with a typed pool timeout, and connections return when the transactions end", func(t *testing.T) {
		pool := newTxTestPool(t, 2)
		ctx := context.Background()

		held := make([]pgx.Tx, 0, 2)
		for range 2 {
			tx, err := pool.Begin(ctx)
			require.NoError(t, err)
			held = append(held, tx)
		}
		require.Equal(t, int32(2), pool.Stat().AcquiredConns())

		waiting, cancel := context.WithTimeout(ctx, 300*time.Millisecond)
		defer cancel()
		started := time.Now()
		err := store.WithTx(waiting, pool, func(*store.Queries) error { return nil })
		elapsed := time.Since(started)

		require.Error(t, err)
		require.ErrorIs(t, err, store.ErrPoolTimeout)
		require.ErrorIs(t, err, context.DeadlineExceeded, "the cause stays reachable")
		assert.GreaterOrEqual(t, elapsed, 250*time.Millisecond, "the caller waited for a connection first")
		assert.Less(t, elapsed, 3*time.Second, "and gave up at its deadline")
		assert.Equal(t, int32(2), pool.Stat().AcquiredConns(), "a timed out caller holds no connection")

		for _, tx := range held {
			require.NoError(t, tx.Rollback(ctx))
		}
		require.Eventually(t, func() bool { return pool.Stat().AcquiredConns() == 0 }, 5*time.Second, 10*time.Millisecond)

		require.NoError(t, store.WithTx(ctx, pool, func(*store.Queries) error { return nil }), "connections return when transactions end")
	})

	t.Run("DB-040 waiters do not queue without bound: each gives up at its own deadline", func(t *testing.T) {
		pool := newTxTestPool(t, 1)
		ctx := context.Background()
		holder, err := pool.Begin(ctx)
		require.NoError(t, err)
		t.Cleanup(func() { _ = holder.Rollback(ctx) })

		const waiters = 20
		var wg sync.WaitGroup
		results := make(chan error, waiters)
		for range waiters {
			wg.Add(1)
			go func() {
				defer wg.Done()
				waiting, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
				defer cancel()
				results <- store.WithTx(waiting, pool, func(*store.Queries) error { return nil })
			}()
		}
		done := make(chan struct{})
		go func() { wg.Wait(); close(done) }()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Fatal("waiters were still queued long after their deadlines")
		}
		close(results)
		for err := range results {
			assert.ErrorIs(t, err, store.ErrPoolTimeout)
		}
	})
}

func TestDB042SessionTimeoutsFire(t *testing.T) {
	ctx := context.Background()

	t.Run("DB-042 a slow statement is cut off with a typed statement timeout", func(t *testing.T) {
		pool := newTimeoutPool(t, 2, map[string]string{"statement_timeout": "300"})

		started := time.Now()
		_, err := pool.Exec(ctx, `SELECT pg_sleep(10)`)

		require.Error(t, err)
		require.ErrorIs(t, store.ClassifyDBError(err), store.ErrStatementTimeout)
		assert.Less(t, time.Since(started), 5*time.Second)
	})

	t.Run("DB-042 a statement that waits for a held lock gets a typed lock timeout", func(t *testing.T) {
		createTxProbeTable(t, "db042_lock_probe")
		pool := newTimeoutPool(t, 3, map[string]string{"lock_timeout": "300"})

		holder, err := pool.Begin(ctx)
		require.NoError(t, err)
		t.Cleanup(func() { _ = holder.Rollback(ctx) })
		_, err = holder.Exec(ctx, `LOCK TABLE db042_lock_probe IN ACCESS EXCLUSIVE MODE`)
		require.NoError(t, err)

		started := time.Now()
		_, err = pool.Exec(ctx, `SELECT count(*) FROM db042_lock_probe`)

		require.Error(t, err)
		require.ErrorIs(t, store.ClassifyDBError(err), store.ErrLockTimeout)
		assert.Less(t, time.Since(started), 5*time.Second)
	})

	t.Run("DB-042 a transaction idle past the limit is killed, the next use gets a typed error, and its writes are gone", func(t *testing.T) {
		createTxProbeTable(t, "db042_idle_probe")
		pool := newTimeoutPool(t, 2, map[string]string{"idle_in_transaction_session_timeout": "400"})

		tx, err := pool.Begin(ctx)
		require.NoError(t, err)
		_, err = tx.Exec(ctx, `INSERT INTO db042_idle_probe (id) VALUES ('written-then-abandoned')`)
		require.NoError(t, err)

		time.Sleep(1200 * time.Millisecond)

		_, err = tx.Exec(ctx, `SELECT 1`)
		require.Error(t, err)
		classified := store.ClassifyDBError(err)
		assert.True(t,
			errors.Is(classified, store.ErrIdleInTransactionTimeout) || errors.Is(classified, store.ErrDBUnavailable),
			"want a typed idle or unavailable error, got %v", err)
		_ = tx.Rollback(ctx)

		assert.Empty(t, probeRows(t, "db042_idle_probe"), "everything the killed transaction wrote rolled back")
		require.NoError(t, store.WithTx(ctx, pool, func(*store.Queries) error { return nil }), "the pool serves the next transaction")
	})

	t.Run("DB-042 the configured timeouts are what a real server session reports", func(t *testing.T) {
		pool := newTimeoutPool(t, 1, map[string]string{
			"statement_timeout":                   "12345",
			"lock_timeout":                        "2345",
			"idle_in_transaction_session_timeout": "34567",
		})
		for setting, want := range map[string]string{
			"statement_timeout":                   "12345ms",
			"lock_timeout":                        "2345ms",
			"idle_in_transaction_session_timeout": "34567ms",
		} {
			var got string
			require.NoError(t, pool.QueryRow(ctx, fmt.Sprintf(`SHOW %s`, setting)).Scan(&got))
			assert.Equal(t, want, got, setting)
		}
	})
}

func TestDB077ServerRestartUnderLoad(t *testing.T) {
	t.Run("DB-077 in-flight queries get a typed error, the pool recovers, and no connection leaks", func(t *testing.T) {
		ctx := context.Background()
		const app = "db077-restart-probe"
		pool := newTimeoutPool(t, 4, map[string]string{"application_name": app})

		const inFlight = 4
		var started sync.WaitGroup
		var finished sync.WaitGroup
		errs := make(chan error, inFlight)
		started.Add(inFlight)
		for range inFlight {
			finished.Add(1)
			go func() {
				defer finished.Done()
				conn, err := pool.Acquire(ctx)
				if err != nil {
					started.Done()
					errs <- err
					return
				}
				defer conn.Release()
				started.Done()
				_, err = conn.Exec(ctx, `SELECT pg_sleep(30)`)
				errs <- err
			}()
		}
		started.Wait()
		require.Eventually(t, func() bool {
			var n int
			_ = testDB.Pool.QueryRow(ctx, `SELECT count(*) FROM pg_stat_activity WHERE application_name = $1 AND state = 'active'`, app).Scan(&n)
			return n == inFlight
		}, 10*time.Second, 50*time.Millisecond)

		// Terminating every backend of the pool is what the connections see when the server restarts.
		_, err := testDB.Pool.Exec(ctx, `SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE application_name = $1`, app)
		require.NoError(t, err)
		finished.Wait()
		close(errs)
		for err := range errs {
			require.Error(t, err)
			assert.ErrorIs(t, store.ClassifyDBError(err), store.ErrDBUnavailable, "in-flight query failed with %v", err)
		}

		require.Eventually(t, func() bool {
			recovered, cancel := context.WithTimeout(ctx, 5*time.Second)
			defer cancel()
			return store.WithTx(recovered, pool, func(*store.Queries) error { return nil }) == nil
		}, 20*time.Second, 100*time.Millisecond, "the pool never served a transaction again")

		var one int
		require.NoError(t, pool.QueryRow(ctx, `SELECT 1`).Scan(&one))
		stat := pool.Stat()
		assert.Zero(t, stat.AcquiredConns(), "no connection is left checked out")
		assert.LessOrEqual(t, stat.TotalConns(), int32(4))
		var live int
		require.NoError(t, testDB.Pool.QueryRow(ctx, `SELECT count(*) FROM pg_stat_activity WHERE application_name = $1`, app).Scan(&live))
		assert.LessOrEqual(t, live, 4, "the server does not hold more sessions than the pool allows")
	})

	t.Run("DB-077 a commit that loses its connection is typed as unavailable", func(t *testing.T) {
		ctx := context.Background()
		const app = "db077-commit-probe"
		pool := newTimeoutPool(t, 1, map[string]string{"application_name": app})

		tx, err := pool.Begin(ctx)
		require.NoError(t, err)
		_, err = tx.Exec(ctx, `SELECT 1`)
		require.NoError(t, err)
		_, err = testDB.Pool.Exec(ctx, `SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE application_name = $1 AND pid <> pg_backend_pid()`, app)
		require.NoError(t, err)

		err = tx.Commit(ctx)
		require.Error(t, err)
		assert.True(t, strings.Contains(err.Error(), "conn") || store.ClassifyDBError(err) != err, "got %v", err)
		assert.ErrorIs(t, store.ClassifyDBError(err), store.ErrDBUnavailable)
	})
}
