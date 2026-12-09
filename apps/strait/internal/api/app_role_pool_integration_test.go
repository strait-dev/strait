//go:build integration

package api

import (
	"context"
	"testing"

	"strait/internal/store"
	"strait/internal/testutil"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"
)

// platformDefaultPool is the application role's scoped pool for the API
// integration tests. A request runs under the project its middleware names, as
// in a deployment; a fixture call whose context names no scope runs as platform
// work. That default is the one place the tests are more permissive than the
// binary, which refuses unscoped statements.
type platformDefaultPool struct {
	*store.ScopedPool
}

func scopedOrPlatform(ctx context.Context) context.Context {
	if _, ok := store.ScopedProject(ctx); ok {
		return ctx
	}
	if _, ok := store.PlatformReasonFrom(ctx); ok {
		return ctx
	}
	return store.PlatformContext(ctx, store.PlatformOperator)
}

func (p platformDefaultPool) Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
	return p.ScopedPool.Exec(scopedOrPlatform(ctx), sql, args...)
}

func (p platformDefaultPool) Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error) {
	return p.ScopedPool.Query(scopedOrPlatform(ctx), sql, args...)
}

func (p platformDefaultPool) QueryRow(ctx context.Context, sql string, args ...any) pgx.Row {
	return p.ScopedPool.QueryRow(scopedOrPlatform(ctx), sql, args...)
}

func (p platformDefaultPool) Begin(ctx context.Context) (pgx.Tx, error) {
	return p.ScopedPool.Begin(scopedOrPlatform(ctx))
}

func (p platformDefaultPool) BeginTx(ctx context.Context, opts pgx.TxOptions) (pgx.Tx, error) {
	return p.ScopedPool.BeginTx(scopedOrPlatform(ctx), opts)
}

func (p platformDefaultPool) SendBatch(ctx context.Context, batch *pgx.Batch) pgx.BatchResults {
	return p.ScopedPool.SendBatch(scopedOrPlatform(ctx), batch)
}

func (p platformDefaultPool) CopyFrom(ctx context.Context, table pgx.Identifier, columns []string, source pgx.CopyFromSource) (int64, error) {
	return p.ScopedPool.CopyFrom(scopedOrPlatform(ctx), table, columns, source)
}

func (p platformDefaultPool) Acquire(ctx context.Context) (*pgxpool.Conn, error) {
	return p.ScopedPool.Acquire(scopedOrPlatform(ctx))
}

// appRoleScopedPool returns a pool of the application role with row level
// security forced, the role a deployment connects as. Tests pass it to
// store.NewWithContextRouting and as ServerDeps.TxPool. Fixtures that need the
// owner role keep using db.Pool.
func appRoleScopedPool(tb testing.TB, db *testutil.TestDB) platformDefaultPool {
	tb.Helper()
	cfg := db.Pool.Config()
	cfg.MaxConns = 10
	cfg.AfterConnect = func(ctx context.Context, conn *pgx.Conn) error {
		_, err := conn.Exec(ctx, "SET ROLE strait_app")
		return err
	}
	pool, err := pgxpool.NewWithConfig(context.Background(), cfg)
	require.NoError(tb, err)
	tb.Cleanup(pool.Close)
	return platformDefaultPool{store.NewScopedPool(pool, pool, false)}
}
