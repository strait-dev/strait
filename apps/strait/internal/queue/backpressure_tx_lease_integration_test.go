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
