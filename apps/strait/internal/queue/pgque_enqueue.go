package queue

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"

	"strait/internal/crashpoint"
	"strait/internal/domain"
	"strait/internal/store"
)

// Enqueue stores the run and sends its ready event in one transaction. A caller
// that already holds a transaction on ctx, as an API request does, gets the
// run in that transaction: a second one would hold another connection of the
// pool while the first waits for it, and a pool full of requests in that state
// serves none of them.
func (q *PgQueQueue) Enqueue(ctx context.Context, run *domain.JobRun) error {
	if tx, held := store.TxFromContext(ctx); held {
		return q.enqueueOnHeldTx(ctx, tx, run)
	}
	ready := normalizePgQueEnqueueStatus(run)
	beginner, ok := q.db.(store.TxBeginner)
	if !ok {
		if err := q.runWriter.Enqueue(ctx, run); err != nil {
			return err
		}
		if err := q.admitRuns(ctx, q.db, []*domain.JobRun{run}); err != nil {
			return err
		}
		if run.Status == domain.RunStateQueued {
			if err := q.sendFreshReadyEvent(ctx, q.db, run); err != nil {
				return err
			}
		}
		return nil
	}

	if ready {
		if err := q.ensureRunRouteCached(ctx, run); err != nil {
			return err
		}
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

func (q *PgQueQueue) EnqueueInTx(ctx context.Context, tx store.DBTX, run *domain.JobRun) error {
	normalizePgQueEnqueueStatus(run)
	if err := q.runWriter.EnqueueInTx(ctx, tx, run); err != nil {
		return err
	}
	if err := q.admitRuns(ctx, tx, []*domain.JobRun{run}); err != nil {
		return err
	}
	// The insert gave the run its state by the database clock; the guess made before it only
	// chose whether to set up the route first.
	if run.Status != domain.RunStateQueued {
		return nil
	}
	crashpoint.Hit(crashpoint.QueueBeforeReadyEvent)
	return q.sendFreshReadyEvent(ctx, tx, run)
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
