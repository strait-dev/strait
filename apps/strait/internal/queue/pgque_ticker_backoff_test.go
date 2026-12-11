//nolint:forcetypeassert // a wrong type in a test double fails the test either way
package queue

import (
	"context"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The ticker runs in a loop the database counts a transaction for on every pass, so a pass that
// made no tick must make the next one wait longer, and a pass that made one must start over.
func TestPgQueRunTickerBacksOffWhileNoTickIsMade(t *testing.T) {
	t.Parallel()
	t.Run("a call that makes no tick doubles the wait up to TickIdleInterval and a tick resets it", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			var (
				mu    sync.Mutex
				calls []time.Duration
			)
			start := time.Now()
			db := &mockDBTX{
				queryRowFn: func(_ context.Context, sql string, _ ...any) pgx.Row {
					require.Contains(t, sql, "pgque.ticker()", "unexpected SQL")
					mu.Lock()
					defer mu.Unlock()
					calls = append(calls, time.Since(start))
					ticked := int64(0)
					if len(calls) == 7 {
						ticked = 1
					}
					return &mockRow{scanFn: func(dest ...any) error {
						*dest[0].(*int64) = ticked
						return nil
					}}
				},
			}
			q := NewPgQueQueue(db, NewPostgresRunWriter(db), PgQueConfig{
				TickInterval:        2 * time.Millisecond,
				TickIdleInterval:    16 * time.Millisecond,
				MaintenanceInterval: time.Hour,
				NackDelay:           time.Hour,
			})

			ctx, cancel := context.WithCancel(t.Context())
			done := make(chan struct{})
			go func() {
				defer close(done)
				q.RunTicker(ctx)
			}()
			time.Sleep(90 * time.Millisecond)
			synctest.Wait()
			cancel()
			<-done

			mu.Lock()
			defer mu.Unlock()
			require.GreaterOrEqual(t, len(calls), 8)
			gaps := make([]time.Duration, 0, len(calls)-1)
			for i := 1; i < len(calls); i++ {
				gaps = append(gaps, calls[i]-calls[i-1])
			}
			ms := time.Millisecond
			assert.Equal(t, []time.Duration{4 * ms, 8 * ms, 16 * ms, 16 * ms, 16 * ms, 16 * ms, 2 * ms}, gaps[:7],
				"each call that made no tick doubles the wait to the idle ceiling, and the call that made one starts over")
		})
	})

	t.Run("the idle ceiling never goes below TickInterval", func(t *testing.T) {
		t.Parallel()
		cfg := PgQueConfig{TickInterval: 3 * time.Second, TickIdleInterval: time.Second}.normalized()
		assert.Equal(t, 3*time.Second, cfg.TickIdleInterval)
	})

	t.Run("an unset ceiling is one second", func(t *testing.T) {
		t.Parallel()
		assert.Equal(t, time.Second, PgQueConfig{}.normalized().TickIdleInterval)
	})
}
