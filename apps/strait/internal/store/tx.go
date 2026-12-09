package store

import (
	"context"
	"errors"
	"fmt"
	mrand "math/rand/v2"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// txConflictMaxRetries is how many times RunInTx runs a transaction again after
// PostgreSQL aborted it for a serialization failure or a deadlock.
const txConflictMaxRetries = 3

// txConflictBackoff is the wait before the first retry. Each later retry
// doubles it.
const txConflictBackoff = 10 * time.Millisecond

// ErrTxConflict means PostgreSQL aborted a transaction because it collided with
// another one. Nothing it wrote was kept.
var ErrTxConflict = errors.New("transaction conflict")

// TxConflictError is the ErrTxConflict that RunInTx returns once it stops
// trying. The driver error stays reachable through errors.As.
type TxConflictError struct {
	Attempts int
	cause    error
}

func (e *TxConflictError) Error() string {
	return fmt.Sprintf("%s after %d attempts: %s", ErrTxConflict, e.Attempts, e.cause)
}

// Unwrap lets errors.Is find ErrTxConflict and errors.As find the driver error.
func (e *TxConflictError) Unwrap() []error { return []error{ErrTxConflict, e.cause} }

// RunInTx runs fn in one transaction and commits it. When PostgreSQL aborts the
// transaction with SQLSTATE 40001 or 40P01, fn runs again in a new one, so fn
// must have no effect outside the database. Every other error is returned as it
// is, after one run.
//
// The context given to fn carries the transaction, and so does the Queries.
//
// Inside a transaction that is already open, fn runs once in a savepoint: only
// the owner of the outer transaction can run its work again.
func (q *Queries) RunInTx(ctx context.Context, fn func(ctx context.Context, q *Queries) error) error {
	if q == nil {
		return errors.New("run in transaction: queries is nil")
	}
	if fn == nil {
		return errors.New("run in transaction: fn is nil")
	}
	beginner, ok := q.db.(TxBeginner)
	if !ok {
		return noTxSupportError("run in transaction")
	}

	retries := txConflictMaxRetries
	if q.joinsOpenTx(ctx) {
		retries = 0
	}

	for attempt := 0; ; attempt++ {
		err := q.runTxOnce(ctx, beginner, fn)
		if err == nil || !isTxConflict(err) {
			return err
		}
		if attempt >= retries {
			return &TxConflictError{Attempts: attempt + 1, cause: err}
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("run in transaction: %w", ctx.Err())
		case <-time.After(txConflictDelay(attempt)):
		}
	}
}

// isolated runs fn so that a statement of it that fails leaves the transaction
// of the caller usable. In an open transaction fn runs in a savepoint, which an
// error from fn rolls back: a unique, foreign key or check violation aborts a
// whole transaction, and a handler that maps the violation to a 4xx may still
// run statements on the request transaction before it answers, which an
// aborted one refuses. Outside a transaction a failed statement aborts nothing,
// and fn runs as it is.
//
// Prefer ON CONFLICT DO NOTHING where the meaning allows it: it costs no round
// trip, and the savepoint costs two.
func (q *Queries) isolated(ctx context.Context, fn func(ctx context.Context, q *Queries) error) error {
	if !q.joinsOpenTx(ctx) {
		return fn(ctx, q)
	}
	if _, ok := q.db.(TxBeginner); !ok {
		return fn(ctx, q)
	}
	return q.RunInTx(ctx, fn)
}

// joinsOpenTx reports whether a Begin on this handle opens a savepoint.
func (q *Queries) joinsOpenTx(ctx context.Context) bool {
	switch unbound(q.db).(type) {
	case pgx.Tx:
		return true
	case *ctxAwareDBTX:
		_, ok := TxFromContext(ctx)
		return ok
	default:
		return false
	}
}

func (q *Queries) runTxOnce(ctx context.Context, beginner TxBeginner, fn func(context.Context, *Queries) error) error {
	tx, err := beginner.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin transaction: %w", classifyBeginError(err))
	}
	defer rollbackTx(ctx, tx)

	if err := fn(ContextWithTx(ctx, tx), q.withDB(tx)); err != nil {
		return err
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit transaction: %w", ClassifyDBError(err))
	}
	return nil
}

func isTxConflict(err error) bool {
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) {
		return false
	}
	return pgErr.Code == "40001" || pgErr.Code == "40P01"
}

// txConflictDelay is a random wait between half and all of the backoff for the
// attempt, so the transactions that collided do not collide again in step.
func txConflictDelay(attempt int) time.Duration {
	ceiling := txConflictBackoff << attempt
	return ceiling/2 + mrand.N(ceiling/2) //nolint:gosec // retry jitter is not security-sensitive
}
