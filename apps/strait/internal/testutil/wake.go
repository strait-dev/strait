//go:build integration || crash

package testutil

import (
	"context"
	"log/slog"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	"strait/internal/testutil/tasks"
	"strait/internal/wake"
)

// WakingPool opens a pool that sends the wakes its commits owe, as the server's
// pool does. A test that expects a listener to be woken writes through one.
func WakingPool(tb testing.TB, connStr string) *pgxpool.Pool {
	tb.Helper()
	cfg, err := pgxpool.ParseConfig(connStr)
	require.NoError(tb, err)
	waker := wake.New(slog.New(slog.DiscardHandler))
	waker.Instrument(cfg)
	pool, err := pgxpool.NewWithConfig(context.Background(), cfg)
	require.NoError(tb, err)

	ctx, cancel := context.WithCancel(context.Background())
	loop := tasks.New(tb)
	loop.Go(func() { waker.Run(ctx, pool) })
	tb.Cleanup(func() {
		cancel()
		loop.Wait()
		pool.Close()
	})
	return pool
}
