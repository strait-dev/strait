package queue

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"

	"strait/internal/store"
)

// routeTxWait is how long a caller that holds a transaction waits for the route
// it needs: for another setup of it, and for the second connection. Past it the
// caller gets an *UnpreparedRoutesError, because the connection it waits for may
// be one that only the end of its own transaction can free.
const routeTxWait = time.Second

// ensureRouteCached creates the route once per process, on a connection of the
// queue's own and never on a caller's transaction: a PgQue queue takes its first
// tick when it is created, and a tick taken inside the transaction that sends an
// event can count that event as already read.
func (q *PgQueQueue) ensureRouteCached(ctx context.Context, state *pgQueRouteState, routeKey, queueName string) error {
	_, holdsTx := store.TxFromContext(ctx)
	return q.setUpRoute(ctx, state, routeKey, queueName, holdsTx)
}

// ensureRouteForSend is ensureRouteCached for a send on db, which is a caller's
// transaction when the send is part of one.
func (q *PgQueQueue) ensureRouteForSend(ctx context.Context, db store.DBTX, state *pgQueRouteState, routeKey string) error {
	_, holdsTx := db.(pgx.Tx)
	if !holdsTx {
		_, holdsTx = store.TxFromContext(ctx)
	}
	return q.setUpRoute(ctx, state, routeKey, state.queueName, holdsTx)
}

func (q *PgQueQueue) setUpRoute(ctx context.Context, state *pgQueRouteState, routeKey, queueName string, holdsTx bool) error {
	if state.configured.Load() {
		return nil
	}
	if routeSetupDeferred(ctx) {
		return &UnpreparedRoutesError{RouteKeys: []string{routeKey}}
	}
	waitCtx := ctx
	if holdsTx {
		var cancel context.CancelFunc
		waitCtx, cancel = context.WithTimeout(ctx, routeTxWait)
		defer cancel()
	}
	waitErr := func(err error) error { return routeWaitError(ctx, routeKey, holdsTx, err) }

	select {
	case state.setup <- struct{}{}:
	case <-waitCtx.Done():
		return waitErr(waitCtx.Err())
	}
	defer func() { <-state.setup }()
	if state.configured.Load() {
		return nil
	}

	db := q.db
	conn, release, pooled, err := store.AcquireConn(waitCtx, q.db)
	if err != nil {
		return waitErr(err)
	}
	if pooled {
		defer release()
		db = conn
	}
	if err := q.ensureRoute(ctx, db, routeKey, queueName); err != nil {
		return err
	}
	state.configured.Store(true)
	return nil
}

// routeWaitError tells the bound on a wait made inside a transaction apart from the end
// of the caller's context.
func routeWaitError(ctx context.Context, routeKey string, holdsTx bool, err error) error {
	if holdsTx && ctx.Err() == nil && errors.Is(err, context.DeadlineExceeded) {
		return &UnpreparedRoutesError{RouteKeys: []string{routeKey}}
	}
	return fmt.Errorf("pgque route setup %s: %w", routeKey, err)
}
