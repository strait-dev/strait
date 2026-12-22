package store

import (
	"context"
	"sync"

	"github.com/jackc/pgx/v5"
)

// ctxTx is the transaction a context carries. end is nil when whoever began the
// transaction does not report how it ends.
type ctxTx struct {
	tx  pgx.Tx
	end *TxEnd
}

func bindTx(ctx context.Context, tx pgx.Tx, end *TxEnd) context.Context {
	return context.WithValue(ctx, ctxTxKey{}, ctxTx{tx: tx, end: end})
}

// TxEnd holds what waits for a transaction to commit (AfterCommit) and what was read in it
// (RememberInTx). Whoever began the transaction reports the commit; one that rolls back is
// reported by nobody, and what it holds is dropped with it.
type TxEnd struct {
	// outer is the transaction a savepoint belongs to: what was done in the savepoint
	// is committed with it.
	outer *TxEnd

	mu         sync.Mutex
	waiting    []func(context.Context)
	remembered map[any]any
}

// ContextWithTxEnd is ContextWithTx for the caller that began tx and tells the returned
// TxEnd when it has committed. tx must not be a savepoint.
func ContextWithTxEnd(ctx context.Context, tx pgx.Tx) (context.Context, *TxEnd) {
	end := &TxEnd{}
	return bindTx(ctx, tx, end), end
}

// contextWithSavepoint binds a savepoint of the transaction ctx carries.
func contextWithSavepoint(ctx context.Context, savepoint pgx.Tx) (context.Context, *TxEnd) {
	var end *TxEnd
	if bound, ok := ctx.Value(ctxTxKey{}).(ctxTx); ok && bound.end != nil {
		end = &TxEnd{outer: bound.end}
	}
	return bindTx(ctx, savepoint, end), end
}

// contextWithBegunTx binds what Begin on this handle returned.
func (q *Queries) contextWithBegunTx(ctx context.Context, tx pgx.Tx) (context.Context, *TxEnd) {
	if q.joinsOpenTx(ctx) {
		return contextWithSavepoint(ctx, tx)
	}
	return ContextWithTxEnd(ctx, tx)
}

// Committed runs what waited for the commit, in the order it was added. The caller has
// given the connection back by then. A nil TxEnd has nothing to run.
func (e *TxEnd) Committed(ctx context.Context) {
	if e == nil {
		return
	}
	e.mu.Lock()
	waiting, remembered := e.waiting, e.remembered
	e.waiting, e.remembered = nil, nil
	e.mu.Unlock()
	if e.outer != nil {
		e.outer.add(waiting...)
		for key, value := range remembered {
			e.outer.remember(key, value)
		}
		return
	}
	for _, fn := range waiting {
		fn(ctx)
	}
}

func (e *TxEnd) add(fns ...func(context.Context)) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.waiting = append(e.waiting, fns...)
}

func (e *TxEnd) remember(key, value any) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.remembered == nil {
		e.remembered = map[any]any{}
	}
	e.remembered[key] = value
}

func (e *TxEnd) recall(key any) (any, bool) {
	e.mu.Lock()
	value, ok := e.remembered[key]
	e.mu.Unlock()
	if !ok && e.outer != nil {
		return e.outer.recall(key)
	}
	return value, ok
}

// RememberInTx keeps value under key for the rest of the transaction that ctx carries, so
// work that asks for it many times reads it once. A savepoint that rolls back takes what it
// read with it. Nothing is kept when nobody reports how the transaction ends.
func RememberInTx(ctx context.Context, key, value any) {
	if bound, ok := ctx.Value(ctxTxKey{}).(ctxTx); ok && bound.end != nil {
		bound.end.remember(key, value)
	}
}

// RecallInTx returns what RememberInTx kept under key in the transaction of ctx.
func RecallInTx(ctx context.Context, key any) (any, bool) {
	if bound, ok := ctx.Value(ctxTxKey{}).(ctxTx); ok && bound.end != nil {
		return bound.end.recall(key)
	}
	return nil, false
}

// AfterCommit runs fn once the transaction that ctx carries has committed and given its
// connection back. fn does not run when the transaction, or a savepoint fn was added in,
// rolls back, nor when nobody reports how the transaction ends.
func AfterCommit(ctx context.Context, fn func(context.Context)) {
	if bound, ok := ctx.Value(ctxTxKey{}).(ctxTx); ok && bound.end != nil {
		bound.end.add(fn)
	}
}

// HoldsConnection reports whether ctx carries an open transaction, which has a connection of
// the pool or takes one with its next statement. Such a caller must not wait for anything that may itself be waiting for a
// connection: when every connection is held by callers that wait, none is ever returned.
func HoldsConnection(ctx context.Context) bool {
	bound, ok := ctx.Value(ctxTxKey{}).(ctxTx)
	return ok && !txHasEnded(bound.tx)
}

// txHasEnded reports whether tx is known to have given its connection back. A
// transaction that cannot tell counts as open.
func txHasEnded(tx pgx.Tx) bool {
	ending, ok := tx.(interface{ hasEnded() bool })
	return ok && ending.hasEnded()
}
