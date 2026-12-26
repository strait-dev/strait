package queue

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"github.com/jackc/pgx/v5"
	"github.com/samber/lo"
	"go.opentelemetry.io/otel"

	"strait/internal/crashpoint"
	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/usage"
)

// Enqueue creates a run, counts it and, when it is due, sends its ready event, all together.
// A trigger with no idempotency key is one statement and one round trip. Any
// other run, and one whose statement could not do everything, takes a transaction.
//
// A caller that already holds a transaction on ctx, as an API request does, gets the run in
// that transaction: a second one would hold another connection of the pool while the first
// waits for it, and a pool full of requests in that state serves none of them.
func (q *PgQueQueue) Enqueue(ctx context.Context, run *domain.JobRun) error {
	if tx, held := store.TxFromContext(ctx); held {
		return q.enqueueOnHeldTx(ctx, tx, run)
	}
	ready := normalizePgQueEnqueueStatus(run)
	beginner, ok := q.db.(store.TxBeginner)
	if !ok {
		return q.enqueueWithoutTx(ctx, run)
	}

	if ready && !q.expectsReadyRoute(run) {
		if err := q.ensureRunRouteCached(ctx, run); err != nil {
			return err
		}
	}
	// The token is in the process before a transaction begins, so no enqueue holds a connection
	// and the bucket row while others wait for either.
	q.runWriter.backpressure.PrepareLease(ctx, run.ProjectID, 1)
	if done, err := q.enqueueInOneStatement(ctx, run, ready); done {
		return err
	}

	// Others may have spent the prepared lease, and the transaction then takes one, which is
	// credited only once it commits.
	ctx, settler := withLeaseSettler(ctx)
	defer settler.settle(false)

	tx, err := beginner.Begin(ctx)
	if err != nil {
		return fmt.Errorf("pgque enqueue: begin tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	if err := q.EnqueueInTx(ctx, tx, run); err != nil {
		return err
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("pgque enqueue: commit: %w", err)
	}
	settler.settle(true)
	return nil
}

// enqueueWithoutTx is Enqueue on a handle that cannot begin a transaction.
func (q *PgQueQueue) enqueueWithoutTx(ctx context.Context, run *domain.JobRun) error {
	if err := q.runWriter.Enqueue(ctx, run); err != nil {
		return err
	}
	if err := q.admitRuns(ctx, q.db, []*domain.JobRun{run}); err != nil {
		return err
	}
	if run.Status != domain.RunStateQueued {
		return nil
	}
	return q.sendFreshReadyEvent(ctx, q.db, run)
}

// enqueueOnHeldTx is Enqueue on the transaction of the caller. A savepoint keeps
// a refused enqueue from leaving the key it claimed or the run it stored in a
// transaction that goes on, as the transaction of its own did.
func (q *PgQueQueue) enqueueOnHeldTx(ctx context.Context, tx pgx.Tx, run *domain.JobRun) error {
	if !normalizePgQueEnqueueStatus(run) || !q.expectsReadyRoute(run) {
		if err := q.ensureRunRoutesInTx(ctx, tx, []*domain.JobRun{run}); err != nil {
			return err
		}
	}
	if done, err := q.enqueueAsWholeTx(ctx, tx, run); done {
		return err
	}
	leaseCtx, stored := leasesOnHeldTx(ctx)
	err := pgx.BeginFunc(leaseCtx, tx, func(savepoint pgx.Tx) error {
		return q.EnqueueInTx(leaseCtx, savepoint, run)
	})
	stored(err == nil)
	return err
}

type finalEnqueueKey struct{}

// WithFinalEnqueue marks ctx as that of a request whose one enqueue is the last thing its transaction does. The
// enqueue may then commit the transaction with its own statement (store.CommitWith), after which nothing of the
// request can be taken back.
func WithFinalEnqueue(ctx context.Context) context.Context {
	return context.WithValue(ctx, finalEnqueueKey{}, true)
}

// enqueueAsWholeTx is enqueueInOneStatement on the transaction of a request that has nothing else to do in it.
// done is false when it wrote nothing, and the transaction then goes on.
func (q *PgQueQueue) enqueueAsWholeTx(ctx context.Context, tx pgx.Tx, run *domain.JobRun) (done bool, err error) {
	if final, _ := ctx.Value(finalEnqueueKey{}).(bool); !final || !store.CanCommitWith(tx) {
		return false, nil
	}
	if !normalizePgQueEnqueueStatus(run) || q.needsEnqueueTx(run) {
		return false, nil
	}
	giveBack, taken := q.takeTokenInHand(ctx, run.ProjectID)
	if !taken {
		return false, nil
	}
	defer func() {
		if !done {
			giveBack()
		}
	}()
	return q.insertInOneStatement(ctx, run, func(ctx context.Context, insert store.RunInsert) error {
		return store.CommitWith(ctx, tx, func(ctx context.Context, db store.DBTX) error {
			return store.InsertRun(ctx, db, run, insert)
		})
	})
}

// takeTokenInHand takes one backpressure token that left the bucket already: one the request was admitted with,
// or one of the process. giveBack returns it to where it came from.
func (q *PgQueQueue) takeTokenInHand(ctx context.Context, projectID string) (giveBack func(), taken bool) {
	b := q.runWriter.backpressure
	if b.admits(projectID, 1, q.db) && spendAdmitted(ctx, projectID) {
		tokens, _ := ctx.Value(admittedKey{}).(*admittedTokens)
		return func() { tokens.left.Add(1) }, true
	}
	if b.takeLocal(projectID) {
		return func() { b.giveLocal(projectID) }, true
	}
	return nil, false
}

// enqueueInOneStatement enqueues with a single statement that commits by itself. done is
// false when it wrote nothing and the run needs a transaction: a key to claim, a route other
// than the expected one, an admission that reads the database, or a backpressure token to fetch.
// A run not due by the process clock takes a transaction too: the database clock decides its
// state, and a run it finds due needs the ready event that only a route set up first can send.
func (q *PgQueQueue) enqueueInOneStatement(ctx context.Context, run *domain.JobRun, ready bool) (done bool, err error) {
	if !ready || q.needsEnqueueTx(run) {
		return false, nil
	}
	if !q.runWriter.backpressure.takeLocal(run.ProjectID) {
		return false, nil
	}
	defer func() {
		if !done {
			q.runWriter.backpressure.giveLocal(run.ProjectID)
		}
	}()
	return q.insertInOneStatement(ctx, run, func(ctx context.Context, insert store.RunInsert) error {
		return store.InsertRun(ctx, q.db, run, insert)
	})
}

// insertInOneStatement creates a due run with everything an enqueue writes in the statement given to insert,
// which stores all of it or nothing. The caller holds the token of the run. done is false when the statement
// stored nothing for lack of something a transaction can get.
func (q *PgQueQueue) insertInOneStatement(
	ctx context.Context, run *domain.JobRun, insertRun func(context.Context, store.RunInsert) error,
) (done bool, err error) {
	count, ok, err := q.countRun(ctx, run)
	if err != nil {
		return true, err
	}
	if !ok {
		return false, nil
	}
	ctx, span := otel.Tracer("strait").Start(ctx, "queue.Enqueue")
	defer span.End()
	defer func() { markSpanError(span, err) }()

	insert, err := prepareRunEnqueue(run)
	if err != nil {
		return true, err
	}
	var writes []store.RunWrite
	if count != nil {
		writes = append(writes, count.Write())
	}
	writes = append(writes, q.newReadyEventWrite(run))
	err = insertRun(ctx, insert.With(true, writes...))
	if errors.Is(err, store.ErrRunWriteMissed) {
		// The lease was taken back, or the job's canary sent the run to another queue.
		span.AddEvent("enqueue needs a transaction")
		return false, nil
	}
	if err != nil {
		return true, enqueueInsertError("enqueue run", err)
	}
	if count != nil {
		count.Done(ctx)
	}
	return true, nil
}

// needsEnqueueTx reports a run that no single statement can enqueue: it has a key to
// claim, a payload in object storage to take, or a worker route that is not set up.
func (q *PgQueQueue) needsEnqueueTx(run *domain.JobRun) bool {
	return run.IdempotencyKey != "" || run.PayloadRef != nil ||
		run.ExecutionMode == domain.ExecutionModeWorker && !q.expectsReadyRoute(run)
}

// EnqueueInTx is Enqueue on the caller's transaction. An error leaves the transaction to be
// rolled back. A caller that reports how its transaction ends (WithTxEnd) keeps the bucket lease
// the enqueue takes, so its enqueues stop asking the bucket row for a token each.
func (q *PgQueQueue) EnqueueInTx(ctx context.Context, tx store.DBTX, run *domain.JobRun) error {
	leaseCtx, stored := leasesOnHeldTx(ctx)
	err := q.enqueueInTx(leaseCtx, tx, run)
	stored(err == nil)
	return err
}

func (q *PgQueQueue) enqueueInTx(ctx context.Context, tx store.DBTX, run *domain.JobRun) (err error) {
	ready := normalizePgQueEnqueueStatus(run)
	ctx, span := otel.Tracer("strait").Start(ctx, "queue.EnqueueInTx")
	defer span.End()
	defer func() { markSpanError(span, err) }()

	insert, err := prepareRunEnqueue(run)
	if err != nil {
		return err
	}
	event, writes, err := q.addReadyWrite(ctx, tx, run, ready, slices.Clone(extraRunWrites(ctx)))
	if err != nil {
		return err
	}
	count, counted, err := q.countRun(ctx, run)
	if err != nil {
		return err
	}
	if count != nil {
		writes = append(writes, count.Write())
	}
	if len(writes) > 0 {
		insert = insert.With(false, writes...)
	}
	if err := q.runWriter.insertInTx(ctx, tx, run, insert); err != nil {
		return err
	}
	if err := q.admitInserted(ctx, tx, run, count, counted); err != nil {
		return err
	}
	// The insert gave the run its state by the database clock; the guess made before it only
	// chose whether to set up the route first.
	if run.Status == domain.RunStateQueued && (event == nil || !event.sent) {
		if err := q.sendFreshReadyEvent(ctx, tx, run); err != nil {
			return err
		}
	}
	beforeEnqueueCommit()
	return nil
}

// beforeEnqueueCommit is the kill point of every enqueue, of one run or of many: the runs and their
// ready events are written and the transaction has not committed.
func beforeEnqueueCommit() {
	crashpoint.Hit(crashpoint.QueueBeforeEnqueueCommit)
}

// addReadyWrite adds to writes the ready event the insert of a due run sends, and returns it. It
// adds none for a worker run whose expected route is not set up: the event is then sent afterwards,
// on the route of the version the insert pinned the run to.
func (q *PgQueQueue) addReadyWrite(
	ctx context.Context, tx store.DBTX, run *domain.JobRun, ready bool, writes []store.RunWrite,
) (*readyEventWrite, []store.RunWrite, error) {
	if !ready || run.ExecutionMode == domain.ExecutionModeWorker && !q.expectsReadyRoute(run) {
		return nil, writes, nil
	}
	// The route is set up on the caller's behalf: a caller that holds this transaction on
	// the only free connection must get an UnpreparedRoutesError instead of waiting.
	routeKey := expectedRouteKey(run)
	if err := q.ensureRouteForSend(ctx, tx, q.routeState(routeKey), routeKey); err != nil {
		return nil, writes, err
	}
	event := q.newReadyEventWrite(run)
	return event, append(writes, event), nil
}

// admitInserted settles the admission of a run the transaction just inserted.
func (q *PgQueQueue) admitInserted(ctx context.Context, tx store.DBTX, run *domain.JobRun, count *usage.Count, counted bool) error {
	if count != nil {
		counted = count.Done(ctx)
	}
	if counted {
		return nil
	}
	return q.admitRuns(ctx, tx, []*domain.JobRun{run})
}

func (q *PgQueQueue) EnqueueBatch(ctx context.Context, runs []*domain.JobRun) (int64, error) {
	if len(runs) == 0 {
		return 0, nil
	}
	if tx, held := store.TxFromContext(ctx); held {
		var inserted int64
		err := pgx.BeginFunc(ctx, tx, func(savepoint pgx.Tx) error {
			var err error
			inserted, err = q.EnqueueBatchInTx(ctx, savepoint, runs)
			return err
		})
		return inserted, err
	}
	normalizePgQueEnqueueStatuses(runs)
	if err := q.ensureRunRoutesCached(ctx, runs); err != nil {
		return 0, err
	}
	beginner, ok := q.db.(store.TxBeginner)
	if !ok {
		inserted, err := q.runWriter.EnqueueBatch(ctx, runs)
		if err != nil {
			return 0, err
		}
		if err := q.admitRuns(ctx, q.db, runs); err != nil {
			return 0, err
		}
		if err := q.sendFreshReadyEvents(ctx, q.db, runs); err != nil {
			return 0, err
		}
		return inserted, nil
	}

	tx, err := beginner.Begin(ctx)
	if err != nil {
		return 0, fmt.Errorf("pgque enqueue batch: begin tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	inserted, err := q.enqueueBatchOnTx(ctx, tx, runs)
	if err != nil {
		return 0, err
	}
	if err := tx.Commit(ctx); err != nil {
		return 0, fmt.Errorf("pgque enqueue batch: commit: %w", err)
	}
	return inserted, nil
}

// EnqueueBatchInTx stores a batch of runs, meters them, and sends their ready
// events on the caller's transaction. The caller owns the commit, so the runs
// become visible together with whatever else the transaction wrote (a batch
// row the runs reference, for example) and vanish with it on rollback.
func (q *PgQueQueue) EnqueueBatchInTx(ctx context.Context, tx store.DBTX, runs []*domain.JobRun) (int64, error) {
	if len(runs) == 0 {
		return 0, nil
	}
	normalizePgQueEnqueueStatuses(runs)
	if err := q.ensureRunRoutesInTx(ctx, tx, runs); err != nil {
		return 0, err
	}
	return q.enqueueBatchOnTx(ctx, tx, runs)
}

// ensureRunRoutesInTx sets up the routes of runs for a caller that holds tx. It
// looks the routes up on tx, and nothing is written when one cannot be set up.
func (q *PgQueQueue) ensureRunRoutesInTx(ctx context.Context, tx store.DBTX, runs []*domain.JobRun) error {
	err := q.CheckRunRoutes(ctx, tx, runs)
	var unprepared *UnpreparedRoutesError
	if !errors.As(err, &unprepared) {
		return err
	}
	for _, routeKey := range unprepared.RouteKeys {
		if err := q.ensureRouteForSend(ctx, tx, q.routeState(routeKey), routeKey); err != nil {
			return err
		}
	}
	return nil
}

// enqueueBatchOnTx creates every run on tx, or fails when one is refused. The routes are set up.
func (q *PgQueQueue) enqueueBatchOnTx(ctx context.Context, tx store.DBTX, runs []*domain.JobRun) (int64, error) {
	if err := createBatch(ctx, tx, runs); err != nil {
		return 0, err
	}
	if err := q.admitRuns(ctx, tx, runs); err != nil {
		return 0, err
	}
	if err := q.sendFreshReadyEvents(ctx, tx, runs); err != nil {
		return 0, err
	}
	return int64(len(runs)), nil
}

// CreateRunsInTx is the run intake of one request: it creates runs on the caller's transaction
// in a number of statements that does not grow with the runs. They may be due, scheduled or
// waiting for a job dependency; only a due run gets a ready event. A run whose idempotency key
// another run holds is not created, and heldBy names that run at its index; a key that comes twice
// goes to the first. Every run created is admitted in one call. throttled takes one backpressure
// token per created run that does not wait, all of them or none.
//
// Any other refusal is an error, and leaves the transaction to be rolled back.
func (q *PgQueQueue) CreateRunsInTx(ctx context.Context, tx store.DBTX, runs []*domain.JobRun, throttled bool) (heldBy []string, err error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "queue.CreateRunsInTx")
	defer span.End()
	defer func() { markSpanError(span, err) }()

	if len(runs) == 0 {
		return nil, nil
	}
	if tx == nil {
		return nil, errors.New("create runs: no transaction")
	}
	normalizePgQueEnqueueStatuses(runs)
	if err := q.ensureRunRoutesInTx(ctx, tx, runs); err != nil {
		return nil, err
	}
	leaseCtx, stored := leasesOnHeldTx(ctx)
	heldBy, err = q.createRuns(leaseCtx, tx, runs, throttled)
	stored(err == nil)
	return heldBy, err
}

func (q *PgQueQueue) createRuns(ctx context.Context, tx store.DBTX, runs []*domain.JobRun, throttled bool) ([]string, error) {
	heldBy, err := claimTriggerKeys(ctx, tx, runs)
	if err != nil {
		return nil, err
	}
	free := runs
	if holdsAny(heldBy) {
		free = lo.Filter(runs, func(_ *domain.JobRun, i int) bool { return heldBy[i] == "" })
	}
	if len(free) == 0 {
		return heldBy, nil
	}
	if throttled {
		due := lo.Reject(free, func(run *domain.JobRun, _ int) bool { return run.Status == domain.RunStateWaiting })
		if err := q.consumeBatchBackpressure(ctx, tx, due, "create runs in tx"); err != nil {
			return nil, err
		}
	}
	if err := insertRuns(ctx, tx, free); err != nil {
		return nil, err
	}
	if err := q.admitRuns(ctx, tx, free); err != nil {
		return nil, err
	}
	if err := q.sendFreshReadyEvents(ctx, tx, free); err != nil {
		return nil, err
	}
	beforeEnqueueCommit()
	return heldBy, nil
}

// normalizePgQueEnqueueStatus guesses, by the clock of this process, whether run will be queued,
// so a caller can set up the route it needs before it holds a transaction. It is a guess: the
// insert gives the run the state the database clock says, and a caller that sends a ready event
// reads run.Status after the insert.
func normalizePgQueEnqueueStatus(run *domain.JobRun) bool {
	if run == nil {
		return false
	}
	if run.Status != "" && run.Status != domain.RunStateQueued {
		return false
	}
	if run.ScheduledAt != nil && run.ScheduledAt.After(store.ProcessNow()) {
		run.Status = domain.RunStateScheduled
		return false
	}
	run.Status = domain.RunStateQueued
	return true
}

func normalizePgQueEnqueueStatuses(runs []*domain.JobRun) {
	for _, run := range runs {
		normalizePgQueEnqueueStatus(run)
	}
}

func (q *PgQueQueue) EnqueueExisting(ctx context.Context, run *domain.JobRun) error {
	if run == nil || run.Status != domain.RunStateQueued {
		return nil
	}
	if err := q.ensureRunRouteCached(ctx, run); err != nil {
		return err
	}
	crashpoint.Hit(crashpoint.QueueBeforeEnqueueExisting)
	if err := q.sendReadyEvent(ctx, q.db, run); err != nil {
		return err
	}
	return q.tickReadyRoute(ctx, run)
}
