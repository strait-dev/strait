//go:build integration

package wake_test

import (
	"context"
	"log/slog"
	"sync/atomic"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/sourcegraph/conc"
	"github.com/stretchr/testify/require"

	"strait/internal/testutil"
	"strait/internal/wake"
)

// countingSender counts the statements a Waker sends.
type countingSender struct {
	db    wake.Execer
	sends atomic.Int64
}

func (c *countingSender) Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
	c.sends.Add(1)
	return c.db.Exec(ctx, sql, args...)
}

// notifyInTransaction is the trigger function this package replaces, kept as the
// benchmark's baseline.
const notifyInTransaction = `
	CREATE OR REPLACE FUNCTION notify_event_outbox() RETURNS trigger LANGUAGE plpgsql AS $$
	BEGIN
		IF EXISTS (SELECT 1 FROM inserted) THEN
			PERFORM pg_notify('strait_outbox', '');
		END IF;
		RETURN NULL;
	END $$`

// BenchmarkCommit commits one event per operation, in a transaction of three
// round trips, from many writers at once. The test database does not wait for
// the disk, so it understates what a NOTIFY costs writers; it measures what the
// hook costs them. Compare with: benchstat -col /wake
func BenchmarkCommit(b *testing.B) {
	ctx := context.Background()
	project := testutil.ID("wake-bench")

	for _, tc := range []struct {
		name   string
		hooked bool
	}{{name: "wake=in-transaction"}, {name: "wake=after-commit", hooked: true}} {
		b.Run(tc.name, func(b *testing.B) {
			require.NoError(b, wakeDB.CleanTables(ctx))
			if !tc.hooked {
				var original string
				require.NoError(b, wakeDB.Pool.QueryRow(ctx,
					`SELECT pg_get_functiondef('notify_event_outbox'::regproc)`).Scan(&original))
				_, err := wakeDB.Pool.Exec(ctx, notifyInTransaction)
				require.NoError(b, err)
				b.Cleanup(func() {
					_, err := wakeDB.Pool.Exec(context.Background(), original)
					require.NoError(b, err)
				})
			}

			cfg, err := pgxpool.ParseConfig(wakeDB.ConnStr)
			require.NoError(b, err)
			cfg.MaxConns = 32
			waker := wake.New(slog.New(slog.DiscardHandler))
			if tc.hooked {
				waker.Instrument(cfg)
			}
			pool, err := pgxpool.NewWithConfig(ctx, cfg)
			require.NoError(b, err)
			b.Cleanup(pool.Close)
			sender := &countingSender{db: pool}
			runCtx, stop := context.WithCancel(ctx)
			var wg conc.WaitGroup
			wg.Go(func() { waker.Run(runCtx, sender) })

			b.ReportAllocs()
			// Eight writers per CPU, 32 on the four of the default test machine.
			b.SetParallelism(8)
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				for pb.Next() {
					err := pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
						_, err := tx.Exec(ctx, insertEvent, project, "bench")
						return err
					})
					if err != nil {
						b.Error(err)
						return
					}
				}
			})
			b.StopTimer()
			stop()
			wg.Wait()
			b.ReportMetric(float64(sender.sends.Load())/float64(b.N), "wakes/op")
		})
	}
}
