//go:build integration

package queue_test

import (
	"context"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/sourcegraph/conc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/queue"
	"strait/internal/store"
)

// routeGuardBound is well above how long a transaction holder may wait for a
// route, and well below the context the tests give the enqueue.
const routeGuardBound = 5 * time.Second

// oneConnectionQueue is a queue of a process that has set up no route, on a pool
// that has no second connection to give.
func oneConnectionQueue(t *testing.T, ctx context.Context) (*queue.PgQueQueue, *pgxpool.Pool) {
	t.Helper()
	cfg := testDB.Pool.Config()
	cfg.MaxConns = 1
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	return queue.NewPgQueQueue(pool, queue.NewPostgresRunWriter(pool), queue.PgQueConfig{}), pool
}

func workerJob(t *testing.T, ctx context.Context, job *domain.Job) *domain.Job {
	t.Helper()
	_, err := testDB.Pool.Exec(ctx, `UPDATE jobs SET dispatch_mode = 'worker', queue_name = 'reports' WHERE id = $1`, job.ID)
	require.NoError(t, err)
	job.ExecutionMode, job.Queue = domain.ExecutionModeWorker, "reports"
	return job
}

func TestDB039_EnqueueInATransactionOnANewRouteFailsInsteadOfWaiting(t *testing.T) {
	one := func(ctx context.Context, q *queue.PgQueQueue, tx store.DBTX, run *domain.JobRun) error {
		return q.EnqueueInTx(ctx, tx, run)
	}
	batch := func(ctx context.Context, q *queue.PgQueQueue, tx store.DBTX, run *domain.JobRun) error {
		_, err := q.EnqueueBatchInTx(ctx, tx, []*domain.JobRun{run})
		return err
	}
	for _, tc := range []struct {
		name    string
		worker  bool
		enqueue func(context.Context, *queue.PgQueQueue, store.DBTX, *domain.JobRun) error
	}{
		{name: "DB-039 one run on the http route", enqueue: one},
		{name: "DB-039 one run on a worker queue", worker: true, enqueue: one},
		{name: "DB-039 a batch on the http route", enqueue: batch},
		{name: "DB-039 a batch on a worker queue", worker: true, enqueue: batch},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			mustClean(t, ctx)
			job := mustCreateJob(t, ctx, mustStore(t), newID())
			if tc.worker {
				job = workerJob(t, ctx, job)
			}
			q, pool := oneConnectionQueue(t, ctx)

			tx, err := pool.Begin(ctx)
			require.NoError(t, err)
			defer func() { _ = tx.Rollback(ctx) }()
			started := time.Now()
			err = tc.enqueue(ctx, q, tx, acceptedRun(job, "first"))

			var unprepared *queue.UnpreparedRoutesError
			require.ErrorAs(t, err, &unprepared)
			assert.Less(t, time.Since(started), routeGuardBound)
			require.NoError(t, tx.Rollback(ctx))

			// Holding nothing, the caller sets the route up, and from then on
			// its transaction needs no second connection.
			require.NoError(t, q.PrepareRoutes(ctx, unprepared.RouteKeys))
			tx, err = pool.Begin(ctx)
			require.NoError(t, err)
			defer func() { _ = tx.Rollback(ctx) }()
			require.NoError(t, tc.enqueue(ctx, q, tx, acceptedRun(job, "second")))
			require.NoError(t, tx.Commit(ctx))

			var runs int
			require.NoError(t, testDB.Pool.QueryRow(ctx, `SELECT count(*) FROM runs`).Scan(&runs))
			assert.Equal(t, 1, runs)
		})
	}
}

// An API request holds its transaction on the context while the trigger
// prepares its route.
func TestDB039_PrepareInsideARequestTransactionDoesNotWaitForASecondConnection(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	mustClean(t, ctx)
	job := workerJob(t, ctx, mustCreateJob(t, ctx, mustStore(t), newID()))
	q, pool := oneConnectionQueue(t, ctx)
	inRequest := func(fn func(context.Context) error) error {
		tx, err := pool.Begin(ctx)
		require.NoError(t, err)
		defer func() { _ = tx.Rollback(ctx) }()
		return fn(store.ContextWithTx(ctx, tx))
	}

	started := time.Now()
	err := inRequest(func(txCtx context.Context) error { return q.PrepareRouteForJob(txCtx, job) })

	var unprepared *queue.UnpreparedRoutesError
	require.ErrorAs(t, err, &unprepared)
	assert.Less(t, time.Since(started), routeGuardBound)

	require.NoError(t, q.PrepareRoutes(ctx, unprepared.RouteKeys))
	started = time.Now()
	require.NoError(t, inRequest(func(txCtx context.Context) error { return q.PrepareRouteForJob(txCtx, job) }))
	assert.Less(t, time.Since(started), time.Second, "a route that is set up needs no connection")
}

// The setup of a route is held by a caller that waits for the pool, and the pool
// is held by the caller that waits for the setup.
func TestDB039_TransactionHolderDoesNotWaitOnAnotherSetupOfItsRoute(t *testing.T) {
	var wg conc.WaitGroup
	defer wg.Wait()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	mustClean(t, ctx)
	job := mustCreateJob(t, ctx, mustStore(t), newID())
	q, pool := oneConnectionQueue(t, ctx)
	tx, err := pool.Begin(ctx)
	require.NoError(t, err)
	defer func() { _ = tx.Rollback(ctx) }()

	outside := make(chan error, 1)
	wg.Go(func() { outside <- q.PrepareRouteForJob(ctx, job) })
	// Long enough for the outside caller to be waiting for the connection.
	time.Sleep(300 * time.Millisecond)

	started := time.Now()
	err = q.EnqueueInTx(ctx, tx, acceptedRun(job, "held"))

	var unprepared *queue.UnpreparedRoutesError
	require.ErrorAs(t, err, &unprepared)
	assert.Less(t, time.Since(started), routeGuardBound)
	require.NoError(t, tx.Rollback(ctx))
	require.NoError(t, <-outside)
}

// A process that restarted has no route set up, and its repair of a run whose ready event was never
// sent is the first to need one. With no connection besides its own it has to set the route up
// between two transactions.
func TestReconcileReadyRunsOnANewRouteWithOneConnection(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	mustClean(t, ctx)
	httpJob := mustCreateJob(t, ctx, mustStore(t), newID())
	onWorker := workerJob(t, ctx, mustCreateJob(t, ctx, mustStore(t), newID()))
	for _, job := range []*domain.Job{httpJob, onWorker} {
		require.NoError(t, queue.NewPostgresRunWriter(testDB.Pool).Enqueue(ctx, &domain.JobRun{
			ID: newID(), JobID: job.ID, ProjectID: job.ProjectID, ExecutionMode: job.ExecutionMode, QueueName: job.Queue,
		}))
	}
	q, _ := oneConnectionQueue(t, ctx)

	t.Run("DUR-060 the reconciler sets up the routes of the runs it re-sends without a second connection", func(t *testing.T) {
		repaired, err := q.ReconcileReadyRuns(ctx, 100)
		require.NoError(t, err)
		assert.EqualValues(t, 2, repaired)
		var events int
		require.NoError(t, testDB.Pool.QueryRow(ctx, `SELECT count(*) FROM strait_pgque_ready_events`).Scan(&events))
		assert.Equal(t, 2, events)
	})
}
