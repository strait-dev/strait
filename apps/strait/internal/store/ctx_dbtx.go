package store

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// ctxTxKey is the unexported context key used to carry a per-request
// transaction through the call chain. Keeping it unexported means store
// callers cannot accidentally stash other values under the same key.
type ctxTxKey struct{}

// ContextWithTx returns a new context carrying the given transaction.
// Store methods called with this context will route their queries through
// the transaction rather than the pool, which is how per-request RLS
// tenant isolation is enforced: the middleware begins a tx, sets
// app.current_project_id on it, and every subsequent query inside the
// request runs on the same tx and therefore sees the same session variable.
func ContextWithTx(ctx context.Context, tx pgx.Tx) context.Context {
	return bindTx(ctx, tx, nil)
}

type withoutTxContext struct {
	context.Context //nolint:containedctx // The type is itself a context that wraps one.
}

func (c withoutTxContext) Value(key any) any {
	if key == (ctxTxKey{}) || key == (readScopeKey{}) {
		return nil
	}
	return c.Context.Value(key)
}

// ContextWithoutTx returns a context that preserves cancellation, deadlines,
// and all non-store values from ctx while hiding any transaction installed by
// ContextWithTx and any read scope. Use it for detached background work that must outlive an
// HTTP request transaction, such as best-effort cleanup after a panic.
func ContextWithoutTx(ctx context.Context) context.Context {
	return withoutTxContext{Context: ctx}
}

// TxFromContext returns the transaction previously stored via ContextWithTx,
// or nil/false if none was set. Exported so middleware and tests can inspect
// the bound transaction without reaching into the store package internals.
func TxFromContext(ctx context.Context) (pgx.Tx, bool) {
	bound, ok := ctx.Value(ctxTxKey{}).(ctxTx)
	return bound.tx, ok
}

// WithSavepoint runs fn on a savepoint of tx, which fn also gets on its context.
// An error from fn undoes only what fn wrote and leaves tx usable.
func WithSavepoint(ctx context.Context, tx pgx.Tx, fn func(context.Context, DBTX) error) error {
	var end *TxEnd
	err := pgx.BeginFunc(ctx, tx, func(savepoint pgx.Tx) error {
		var spCtx context.Context
		spCtx, end = contextWithSavepoint(ctx, savepoint)
		return fn(spCtx, savepoint)
	})
	if err == nil {
		end.Committed(ctx)
	}
	return err
}

// ctxAwareDBTX wraps a pool-level DBTX and transparently routes each call
// through the transaction in the context when one is present, and otherwise
// behind the project setting of the context's read scope. Store methods
// continue to invoke q.db.Exec/Query/QueryRow unchanged; the wrapper picks
// the correct target at call time.
//
// This is the mechanism that makes Postgres RLS actually enforce tenant
// isolation under a connection pool. Without it, SetProjectContext's
// transaction-local set_config call has no effect on subsequent queries
// because each pool.Exec runs in its own implicit transaction.
type ctxAwareDBTX struct {
	pool DBTX
}

func (c *ctxAwareDBTX) Exec(ctx context.Context, sql string, arguments ...any) (pgconn.CommandTag, error) {
	if tx, ok := TxFromContext(ctx); ok {
		return tx.Exec(ctx, sql, arguments...)
	}
	if scope, ok := readScopeFromContext(ctx); ok {
		return scope.exec(ctx, scope.on(c.pool), sql, arguments)
	}
	return c.pool.Exec(ctx, sql, arguments...)
}

func (c *ctxAwareDBTX) Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error) {
	if tx, ok := TxFromContext(ctx); ok {
		return tx.Query(ctx, sql, args...)
	}
	if scope, ok := readScopeFromContext(ctx); ok {
		return scope.query(ctx, scope.on(c.pool), sql, args)
	}
	return c.pool.Query(ctx, sql, args...)
}

func (c *ctxAwareDBTX) QueryRow(ctx context.Context, sql string, args ...any) pgx.Row {
	if tx, ok := TxFromContext(ctx); ok {
		return tx.QueryRow(ctx, sql, args...)
	}
	if scope, ok := readScopeFromContext(ctx); ok {
		return scope.queryRow(ctx, scope.on(c.pool), sql, args)
	}
	return c.pool.QueryRow(ctx, sql, args...)
}

// SendBatch routes a batch as the other statements are routed.
func (c *ctxAwareDBTX) SendBatch(ctx context.Context, batch *pgx.Batch) pgx.BatchResults {
	if tx, ok := TxFromContext(ctx); ok {
		return tx.SendBatch(ctx, batch)
	}
	sender, ok := c.pool.(batchSender)
	if !ok {
		return failedBatch{err: errCannotBind}
	}
	return sender.SendBatch(ctx, batch)
}

func (c *ctxAwareDBTX) Begin(ctx context.Context) (pgx.Tx, error) {
	if tx, ok := TxFromContext(ctx); ok {
		return tx.Begin(ctx)
	}
	pool := c.pool
	scope, scoped := readScopeFromContext(ctx)
	if scoped {
		pool = scope.on(pool)
	}
	beginner, ok := pool.(TxBeginner)
	if !ok {
		return nil, noTxSupportError("begin")
	}
	if scoped {
		return scope.begin(ctx, pool, beginner.Begin)
	}
	return beginner.Begin(ctx)
}

func (c *ctxAwareDBTX) BeginTx(ctx context.Context, opts pgx.TxOptions) (pgx.Tx, error) {
	if tx, ok := TxFromContext(ctx); ok {
		if opts != (pgx.TxOptions{}) {
			return nil, errors.New("nested transactions do not support custom transaction options")
		}
		return tx.Begin(ctx)
	}
	pool := c.pool
	scope, scoped := readScopeFromContext(ctx)
	if scoped {
		pool = scope.on(pool)
	}
	beginner, ok := pool.(TxBeginnerOptions)
	if !ok {
		return nil, noTxSupportError("begin with options")
	}
	if scoped {
		return scope.begin(ctx, pool, func(ctx context.Context) (pgx.Tx, error) { return beginner.BeginTx(ctx, opts) })
	}
	return beginner.BeginTx(ctx, opts)
}

func (c *ctxAwareDBTX) deferStatement(ctx context.Context, stmt Deferred) (bool, error) {
	tx, ok := TxFromContext(ctx)
	if !ok {
		return false, nil
	}
	inner, ok := tx.(deferrer)
	if !ok {
		return false, nil
	}
	return inner.deferStatement(ctx, stmt)
}

// NewWithContextRouting constructs a Queries whose underlying DBTX routes
// through a per-request transaction when the caller's context carries one,
// and otherwise falls through to the given pool. Use this constructor for
// the API server, where the rls middleware wraps each request in a tx.
// Use the plain New constructor for worker / scheduler processes that do
// not have per-request scope.
func NewWithContextRouting(pool DBTX) *Queries {
	return New(RouteByContext(pool))
}

// RouteByContext returns pool with each statement routed as NewWithContextRouting
// routes it: into the request's transaction, or under its read scope, which holds it
// to the request's project and bounds the wait for a connection.
func RouteByContext(pool DBTX) DBTX { return &ctxAwareDBTX{pool: pool} }
