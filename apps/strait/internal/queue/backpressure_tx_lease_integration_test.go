//go:build integration

package queue_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"strait/internal/domain"
	"strait/internal/queue"
	"strait/internal/store"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// DUR-320: a project is never admitted more than its bucket kept. A caller
// transaction that rolls back returns its tokens to the bucket row, so none of
// them may stay in memory as a lease.
func TestIntegration_DUR320_ARolledBackCallerTransactionAdmitsNothingExtra(t *testing.T) {
	ctx := context.Background()
	mustClean(t, ctx)
	st := mustStore(t)

	const bucket = 10
	projectID := newID()
	job := mustCreateJob(t, ctx, st, projectID)
	bp := queue.NewBackpressure(testDB.Pool, queue.BackpressureConfig{
		DefaultMaxTokens:    bucket,
		DefaultRefillPerSec: 0,
		LocalLeaseSize:      bucket,
	}, true)
	q := queue.NewPgQueQueue(testDB.Pool, queue.NewPostgresRunWriter(testDB.Pool, queue.WithBackpressureController(bp)),
		queue.PgQueConfig{TickInterval: 10 * time.Millisecond, ConsumerName: "dur320-" + newID()})
	require.NoError(t, q.PrepareRouteForJob(ctx, job))

	errRollBack := errors.New("roll back on purpose")
	for range 3 {
		err := mustWithTx(ctx, func(txCtx context.Context, tx store.DBTX) error {
			if err := q.EnqueueInTx(txCtx, tx, acceptedRun(job, "")); err != nil {
				return err
			}
			return errRollBack
		})
		require.ErrorIs(t, err, errRollBack)
	}

	admitted := 0
	for range 3 * bucket {
		err := q.Enqueue(ctx, acceptedRun(job, ""))
		if errors.Is(err, queue.ErrEnqueueThrottled) {
			break
		}
		require.NoError(t, err)
		admitted++
	}
	assert.Equal(t, bucket, admitted, "the bucket kept %d tokens, so exactly %d runs are admitted", bucket, bucket)

	var runs int
	require.NoError(t, testDB.Pool.QueryRow(ctx, `SELECT count(*) FROM runs WHERE project_id = $1`, projectID).Scan(&runs))
	assert.Equal(t, bucket, runs)
}

// DUR-320: the enqueue path that owns its transaction keeps the lease, and the
// lease is spent before the bucket is asked again.
func TestIntegration_DUR320_ACommittedEnqueueFillsTheLease(t *testing.T) {
	ctx := context.Background()
	mustClean(t, ctx)
	st := mustStore(t)

	projectID := newID()
	job := mustCreateJob(t, ctx, st, projectID)
	bp := queue.NewBackpressure(testDB.Pool, queue.BackpressureConfig{
		DefaultMaxTokens:    100,
		DefaultRefillPerSec: 0,
		LocalLeaseSize:      10,
	}, true)
	q := queue.NewPgQueQueue(testDB.Pool, queue.NewPostgresRunWriter(testDB.Pool, queue.WithBackpressureController(bp)),
		queue.PgQueConfig{TickInterval: 10 * time.Millisecond, ConsumerName: "dur320b-" + newID()})
	require.NoError(t, q.PrepareRouteForJob(ctx, job))

	for range 5 {
		require.NoError(t, q.Enqueue(ctx, &domain.JobRun{
			ID: newID(), JobID: job.ID, ProjectID: projectID, TriggeredBy: domain.TriggerCron,
			QueueName: job.Queue, ExecutionMode: job.ExecutionMode,
		}))
	}

	var tokens float64
	require.NoError(t, testDB.Pool.QueryRow(ctx,
		`SELECT tokens FROM project_rate_limits WHERE project_id = $1`, projectID).Scan(&tokens))
	assert.InDelta(t, 90, tokens, 0.5, "five runs took one lease of ten from the bucket, not five separate statements")
}

// DUR-320: an enqueue on a request transaction takes its lease once the request
// commits, so triggers of one project do not each lock the bucket row until
// their own commit. A request that rolls back leaves the bucket as it was.
func TestIntegration_DUR320_AnEnqueueOnAHeldTransactionFillsTheLeaseAtCommit(t *testing.T) {
	ctx := context.Background()
	mustClean(t, ctx)
	st := mustStore(t)

	projectID := newID()
	job := mustCreateJob(t, ctx, st, projectID)
	bp := queue.NewBackpressure(testDB.Pool, queue.BackpressureConfig{
		DefaultMaxTokens:    100,
		DefaultRefillPerSec: 0,
		LocalLeaseSize:      10,
	}, true)
	q := queue.NewPgQueQueue(testDB.Pool, queue.NewPostgresRunWriter(testDB.Pool, queue.WithBackpressureController(bp)),
		queue.PgQueConfig{TickInterval: 10 * time.Millisecond, ConsumerName: "dur320c-" + newID()})
	require.NoError(t, q.PrepareRouteForJob(ctx, job))

	bucket := func() float64 {
		var tokens float64
		require.NoError(t, testDB.Pool.QueryRow(ctx,
			`SELECT tokens FROM project_rate_limits WHERE project_id = $1`, projectID).Scan(&tokens))
		return tokens
	}
	// request is one request: a transaction of its own that reports how it ended.
	request := func(commit bool) {
		tx, err := testDB.Pool.Begin(ctx)
		require.NoError(t, err)
		var onCommit, onRollback []func()
		reqCtx := queue.WithTxEnd(store.ContextWithTx(ctx, tx), func(afterCommit, afterRollback func()) bool {
			onCommit, onRollback = append(onCommit, afterCommit), append(onRollback, afterRollback)
			return true
		})
		require.NoError(t, q.Enqueue(reqCtx, acceptedRun(job, "")))
		end, hooks := tx.Rollback, onRollback
		if commit {
			end, hooks = tx.Commit, onCommit
		}
		require.NoError(t, end(ctx))
		for _, hook := range hooks {
			hook()
		}
	}

	t.Run("DUR-320 committed requests take one lease of ten from the bucket", func(t *testing.T) {
		for range 5 {
			request(true)
		}
		assert.InDelta(t, 90, bucket(), 0.5, "five runs took one lease, not five separate tokens")
	})

	t.Run("DUR-320 a request that rolls back returns its tokens and keeps no lease", func(t *testing.T) {
		before := bucket()
		for range 3 {
			request(false)
		}
		assert.InDelta(t, before, bucket(), 0.5, "the rolled back requests changed nothing in the bucket")
	})
}

// DUR-321: a request that enqueues several runs on its one transaction does not
// wait for its own lease refill. The refill is credited when the request commits,
// so a second enqueue that waited for it would wait for the request to end.
func TestIntegration_DUR321_ARequestThatEnqueuesSeveralRunsDoesNotWaitOnItsOwnRefill(t *testing.T) {
	ctx := context.Background()
	mustClean(t, ctx)
	st := mustStore(t)

	projectID := newID()
	job := mustCreateJob(t, ctx, st, projectID)
	bp := queue.NewBackpressure(testDB.Pool, queue.BackpressureConfig{
		DefaultMaxTokens:    100,
		DefaultRefillPerSec: 0,
		LocalLeaseSize:      10,
	}, true)
	q := queue.NewPgQueQueue(testDB.Pool, queue.NewPostgresRunWriter(testDB.Pool, queue.WithBackpressureController(bp)),
		queue.PgQueConfig{TickInterval: 10 * time.Millisecond, ConsumerName: "dur321-" + newID()})
	require.NoError(t, q.PrepareRouteForJob(ctx, job))

	bucket := func() float64 {
		var tokens float64
		require.NoError(t, testDB.Pool.QueryRow(ctx,
			`SELECT tokens FROM project_rate_limits WHERE project_id = $1`, projectID).Scan(&tokens))
		return tokens
	}

	tx, err := testDB.Pool.Begin(ctx)
	require.NoError(t, err)
	defer func() { _ = tx.Rollback(ctx) }()
	var onCommit []func()
	reqCtx := queue.WithTxEnd(store.ContextWithTx(ctx, tx), func(afterCommit, _ func()) bool {
		onCommit = append(onCommit, afterCommit)
		return true
	})
	budget, cancel := context.WithTimeout(reqCtx, 10*time.Second)
	defer cancel()
	for range 3 {
		require.NoError(t, q.Enqueue(budget, acceptedRun(job, "")), "an enqueue after the first one on the request transaction must not wait for the request to end")
	}
	require.NoError(t, tx.Commit(ctx))
	for _, hook := range onCommit {
		hook()
	}

	assert.InDelta(t, 90, bucket(), 0.5, "three runs took one lease of ten from the bucket")

	for range 7 {
		require.NoError(t, q.Enqueue(ctx, acceptedRun(job, "")))
	}
	assert.InDelta(t, 90, bucket(), 0.5, "the seven tokens the request left were spent without the bucket row")
	require.NoError(t, q.Enqueue(ctx, acceptedRun(job, "")))
	assert.InDelta(t, 80, bucket(), 0.5, "the next run took a lease of its own")
}

// DUR-321: the lease a request keeps for its own later enqueues is not stranded
// until the commit, so a request can use the whole bucket, and no more.
func TestIntegration_DUR321_ARequestCanSpendTheWholeBucket(t *testing.T) {
	ctx := context.Background()
	mustClean(t, ctx)
	st := mustStore(t)

	const bucket = 100
	projectID := newID()
	job := mustCreateJob(t, ctx, st, projectID)
	bp := queue.NewBackpressure(testDB.Pool, queue.BackpressureConfig{
		DefaultMaxTokens:    bucket,
		DefaultRefillPerSec: 0,
		LocalLeaseSize:      32,
	}, true)
	q := queue.NewPgQueQueue(testDB.Pool, queue.NewPostgresRunWriter(testDB.Pool, queue.WithBackpressureController(bp)),
		queue.PgQueConfig{TickInterval: 10 * time.Millisecond, ConsumerName: "dur321b-" + newID()})
	require.NoError(t, q.PrepareRouteForJob(ctx, job))

	tx, err := testDB.Pool.Begin(ctx)
	require.NoError(t, err)
	defer func() { _ = tx.Rollback(ctx) }()
	var onCommit []func()
	reqCtx := queue.WithTxEnd(store.ContextWithTx(ctx, tx), func(afterCommit, _ func()) bool {
		onCommit = append(onCommit, afterCommit)
		return true
	})
	for i := range bucket {
		require.NoError(t, q.Enqueue(reqCtx, acceptedRun(job, "")), "run %d of the %d the bucket holds", i+1, bucket)
	}
	err = q.Enqueue(reqCtx, acceptedRun(job, ""))
	require.ErrorIs(t, err, queue.ErrEnqueueThrottled, "the bucket held %d tokens", bucket)
	require.NoError(t, tx.Commit(ctx))
	for _, hook := range onCommit {
		hook()
	}

	var runs int
	require.NoError(t, testDB.Pool.QueryRow(ctx, `SELECT count(*) FROM runs WHERE project_id = $1`, projectID).Scan(&runs))
	assert.Equal(t, bucket, runs)
}

// DUR-320: a caller that creates runs on its own transaction with EnqueueInTx, as a workflow
// transition does, takes a lease once its transaction commits. A token per run would lock the
// bucket row of the project until each commit, and every transition of the project would queue
// behind it.
func TestIntegration_DUR320_EnqueueInTxOnAReportingTransactionFillsTheLeaseAtCommit(t *testing.T) {
	ctx := context.Background()
	mustClean(t, ctx)
	st := mustStore(t)

	projectID := newID()
	job := mustCreateJob(t, ctx, st, projectID)
	bp := queue.NewBackpressure(testDB.Pool, queue.BackpressureConfig{
		DefaultMaxTokens:    100,
		DefaultRefillPerSec: 0,
		LocalLeaseSize:      10,
	}, true)
	q := queue.NewPgQueQueue(testDB.Pool, queue.NewPostgresRunWriter(testDB.Pool, queue.WithBackpressureController(bp)),
		queue.PgQueConfig{TickInterval: 10 * time.Millisecond, ConsumerName: "dur320d-" + newID()})
	require.NoError(t, q.PrepareRouteForJob(ctx, job))

	bucket := func() float64 {
		var tokens float64
		require.NoError(t, testDB.Pool.QueryRow(ctx,
			`SELECT tokens FROM project_rate_limits WHERE project_id = $1`, projectID).Scan(&tokens))
		return tokens
	}
	transition := func(commit bool) {
		tx, err := testDB.Pool.Begin(ctx)
		require.NoError(t, err)
		var onCommit, onRollback []func()
		txCtx := queue.WithTxEnd(store.ContextWithTx(ctx, tx), func(afterCommit, afterRollback func()) bool {
			onCommit, onRollback = append(onCommit, afterCommit), append(onRollback, afterRollback)
			return true
		})
		require.NoError(t, q.EnqueueInTx(txCtx, tx, acceptedRun(job, "")))
		end, hooks := tx.Rollback, onRollback
		if commit {
			end, hooks = tx.Commit, onCommit
		}
		require.NoError(t, end(ctx))
		for _, hook := range hooks {
			hook()
		}
	}

	t.Run("DUR-320 five committed transitions take one lease of ten from the bucket", func(t *testing.T) {
		for range 5 {
			transition(true)
		}
		assert.InDelta(t, 90, bucket(), 0.5, "five runs took one lease, not five separate tokens")
	})

	t.Run("DUR-320 a transition that rolls back returns its tokens and keeps no lease", func(t *testing.T) {
		before := bucket()
		for range 12 {
			transition(false)
		}
		// The lease the five commits left is spent first, and nothing the rolled back ones took stays.
		assert.InDelta(t, before, bucket(), 0.5)
		var runs int
		require.NoError(t, testDB.Pool.QueryRow(ctx, `SELECT count(*) FROM runs WHERE project_id = $1`, projectID).Scan(&runs))
		assert.Equal(t, 5, runs)
	})
}

// A transaction that begins after PrepareLease spends tokens from the process lease: it takes none
// from the bucket row, which it would otherwise lock until its commit.
func TestIntegration_PrepareLeaseLetsATransitionSkipTheBucketRow(t *testing.T) {
	ctx := context.Background()
	mustClean(t, ctx)
	st := mustStore(t)

	projectID := newID()
	job := mustCreateJob(t, ctx, st, projectID)
	bp := queue.NewBackpressure(testDB.Pool, queue.BackpressureConfig{
		DefaultMaxTokens:    100,
		DefaultRefillPerSec: 0,
		LocalLeaseSize:      10,
	}, true)
	q := queue.NewPgQueQueue(testDB.Pool, queue.NewPostgresRunWriter(testDB.Pool, queue.WithBackpressureController(bp)),
		queue.PgQueConfig{TickInterval: 10 * time.Millisecond, ConsumerName: "preplease-" + newID()})
	require.NoError(t, q.PrepareRouteForJob(ctx, job))

	bucket := func() float64 {
		var tokens float64
		require.NoError(t, testDB.Pool.QueryRow(ctx,
			`SELECT tokens FROM project_rate_limits WHERE project_id = $1`, projectID).Scan(&tokens))
		return tokens
	}

	q.PrepareLeases(ctx, []string{projectID})
	require.InDelta(t, 90, bucket(), 0.5, "the prepared lease is one lease of ten")

	// The bucket row is locked by another transaction for the whole of this one, so a transition
	// that asked it for a token would wait.
	blocker, err := testDB.Pool.Begin(ctx)
	require.NoError(t, err)
	defer func() { _ = blocker.Rollback(ctx) }()
	_, err = blocker.Exec(ctx, `SELECT 1 FROM project_rate_limits WHERE project_id = $1 FOR UPDATE`, projectID)
	require.NoError(t, err)

	tx, err := testDB.Pool.Begin(ctx)
	require.NoError(t, err)
	var onCommit []func()
	txCtx := queue.WithTxEnd(store.ContextWithTx(ctx, tx), func(afterCommit, _ func()) bool {
		onCommit = append(onCommit, afterCommit)
		return true
	})
	locked, cancel := context.WithTimeout(txCtx, 2*time.Second)
	defer cancel()
	for range 4 {
		require.NoError(t, q.EnqueueInTx(locked, tx, acceptedRun(job, "")), "a prepared lease needs no bucket row")
	}
	require.NoError(t, tx.Commit(ctx))
	for _, hook := range onCommit {
		hook()
	}
	require.NoError(t, blocker.Rollback(ctx))

	assert.InDelta(t, 90, bucket(), 0.5, "four runs spent four tokens of the lease and none of the bucket")
}
