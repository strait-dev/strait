package queue

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel"

	"strait/internal/crashpoint"
	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/usage"
)

// Enqueue creates a run, counts it and, when it is due, sends its ready event, all together.
// A trigger of an HTTP job with no idempotency key is one statement and one round trip. Any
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

	if ready {
		if err := q.ensureRunRouteCached(ctx, run); err != nil {
			return err
		}
	}
	if done, err := q.enqueueInOneStatement(ctx, run, ready); done {
		return err
	}

	// The backpressure lease is credited only once this transaction commits.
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
	if err := q.ensureRunRoutesInTx(ctx, tx, []*domain.JobRun{run}); err != nil {
		return err
	}
	leaseCtx, stored := leasesOnHeldTx(ctx)
	err := pgx.BeginFunc(leaseCtx, tx, func(savepoint pgx.Tx) error {
		return q.EnqueueInTx(leaseCtx, savepoint, run)
	})
	stored(err == nil)
	return err
}

// enqueueInOneStatement enqueues with a single statement that commits by itself. done is
// false when it wrote nothing and the run needs a transaction: a key to claim, a route the
// insert decides, an admission that reads the database, or a backpressure token to fetch.
// A run not due by the process clock takes a transaction too: the database clock decides its
// state, and a run it finds due needs the ready event that only a route set up first can send.
func (q *PgQueQueue) enqueueInOneStatement(ctx context.Context, run *domain.JobRun, ready bool) (done bool, err error) {
	if !ready || needsEnqueueTx(run) {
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

	count, ok, err := q.countRun(ctx, run)
	if err != nil {
		return true, err
	}
	if !ok {
		return false, nil
	}
	ctx, span := otel.Tracer("strait").Start(ctx, "queue.Enqueue")
	defer span.End()

	insert, err := prepareRunEnqueue(run)
	if err != nil {
		return true, err
	}
	var writes []store.RunWrite
	if count != nil {
		writes = append(writes, count.Write())
	}
	writes = append(writes, q.newReadyEventWrite(run))
	err = store.InsertRun(ctx, q.db, run, insert.With(true, writes...))
	if errors.Is(err, store.ErrRunWriteMissed) {
		// The lease was taken back, or the job's canary sent the run to a worker queue.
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
// claim, or a route the insert decides.
func needsEnqueueTx(run *domain.JobRun) bool {
	return run.IdempotencyKey != "" || run.ExecutionMode == domain.ExecutionModeWorker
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

func (q *PgQueQueue) enqueueInTx(ctx context.Context, tx store.DBTX, run *domain.JobRun) error {
	ready := normalizePgQueEnqueueStatus(run)
	ctx, span := otel.Tracer("strait").Start(ctx, "queue.EnqueueInTx")
	defer span.End()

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
	crashpoint.Hit(crashpoint.QueueBeforeEnqueueCommit)
	return nil
}

// addReadyWrite adds to writes the ready event the insert of a due HTTP run sends, and
// returns it. A worker run's route follows from the version the insert pins it to, so
// its event is sent afterwards.
func (q *PgQueQueue) addReadyWrite(
	ctx context.Context, tx store.DBTX, run *domain.JobRun, ready bool, writes []store.RunWrite,
) (*readyEventWrite, []store.RunWrite, error) {
	if !ready || run.ExecutionMode == domain.ExecutionModeWorker {
		return nil, writes, nil
	}
	// The route is set up on the caller's behalf: a caller that holds this transaction on
	// the only free connection must get an UnpreparedRoutesError instead of waiting.
	if err := q.ensureRouteForSend(ctx, tx, q.routeState(pgQueHTTPRouteKey), pgQueHTTPRouteKey); err != nil {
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
		if err := q.admitInsertedRuns(ctx, q.db, runs, inserted); err != nil {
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

func (q *PgQueQueue) enqueueBatchOnTx(ctx context.Context, tx store.DBTX, runs []*domain.JobRun) (int64, error) {
	inserted, err := NewPostgresRunWriter(tx).EnqueueBatch(ctx, runs)
	if err != nil {
		return 0, err
	}
	if err := q.admitInsertedRuns(ctx, tx, runs, inserted); err != nil {
		return 0, err
	}
	if err := q.sendFreshReadyEvents(ctx, tx, runs); err != nil {
		return 0, err
	}
	return inserted, nil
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
