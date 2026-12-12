//go:build integration

package queue_test

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/queue"
	"strait/internal/store"
)

// DUR-321: a project is never admitted more than its bucket kept, however its tokens move between
// the bucket row, the lease a process prepared ahead of its transactions and the transactions that
// commit or roll back. A lease is tokens already taken from the row, so the runs that exist never
// exceed the bucket, and a rollback loses tokens at worst (the project is admitted less).
func TestIntegration_DUR321_ConcurrentAdmissionNeverPassesTheBucket(t *testing.T) {
	const (
		bucket  = 100
		workers = 16
	)
	ctx := context.Background()

	newQueue := func(t *testing.T) (*queue.PgQueQueue, *domain.Job, string) {
		t.Helper()
		mustClean(t, ctx)
		projectID := newID()
		job := mustCreateJob(t, ctx, mustStore(t), projectID)
		bp := queue.NewBackpressure(testDB.Pool, queue.BackpressureConfig{
			DefaultMaxTokens:    bucket,
			DefaultRefillPerSec: 0,
			LocalLeaseSize:      10,
		}, true)
		q := queue.NewPgQueQueue(testDB.Pool, queue.NewPostgresRunWriter(testDB.Pool, queue.WithBackpressureController(bp)),
			queue.PgQueConfig{TickInterval: 10 * time.Millisecond, ConsumerName: "dur321-" + newID()})
		require.NoError(t, q.PrepareRouteForJob(ctx, job))
		return q, job, projectID
	}

	// heldEnqueue enqueues runs on a transaction the caller ends, as a workflow transition does,
	// and commits it unless rollback is set.
	heldEnqueue := func(q *queue.PgQueQueue, job *domain.Job, runs int, rollback bool) error {
		tx, err := testDB.Pool.Begin(ctx)
		if err != nil {
			return err
		}
		var onCommit, onRollback []func()
		txCtx := queue.WithTxEnd(store.ContextWithTx(ctx, tx), func(afterCommit, afterRollback func()) bool {
			onCommit = append(onCommit, afterCommit)
			onRollback = append(onRollback, afterRollback)
			return true
		})
		batch := make([]*domain.JobRun, runs)
		for i := range batch {
			batch[i] = acceptedRun(job, "")
		}
		if err := q.EnqueueThrottledBatchInTx(txCtx, tx, batch); err != nil {
			_ = tx.Rollback(ctx)
			for _, hook := range onRollback {
				hook()
			}
			return err
		}
		if rollback {
			err := tx.Rollback(ctx)
			for _, hook := range onRollback {
				hook()
			}
			return err
		}
		if err := tx.Commit(ctx); err != nil {
			for _, hook := range onRollback {
				hook()
			}
			return err
		}
		for _, hook := range onCommit {
			hook()
		}
		return nil
	}

	runCount := func(t *testing.T, projectID string) int {
		t.Helper()
		var n int
		require.NoError(t, testDB.Pool.QueryRow(ctx, `SELECT count(*) FROM runs WHERE project_id = $1`, projectID).Scan(&n))
		return n
	}

	// drive runs workers that each repeat their kind of enqueue until the bucket refuses them. A
	// step holds one connection of the pool, and the one that prepares a lease needs another, so at
	// most all but one connection are held at a time: more would make the workers wait for each other.
	drive := func(t *testing.T, q *queue.PgQueQueue, projectID string, step func(worker, round int) error) {
		t.Helper()
		holders := make(chan struct{}, max(int(testDB.Pool.Config().MaxConns)-1, 1))
		var wg sync.WaitGroup
		var failures atomic.Int64
		for worker := range workers {
			wg.Go(func() {
				for round := range 4 * bucket {
					holders <- struct{}{}
					err := step(worker, round)
					<-holders
					if errors.Is(err, queue.ErrEnqueueThrottled) {
						return
					}
					if err != nil {
						failures.Add(1)
						t.Errorf("worker %d round %d: %v", worker, round, err)
						return
					}
				}
			})
		}
		wg.Wait()
		require.Zero(t, failures.Load())
	}

	t.Run("prepared leases, request transactions and batches that commit admit exactly the bucket", func(t *testing.T) {
		q, job, projectID := newQueue(t)
		drive(t, q, projectID, func(worker, round int) error {
			switch worker % 4 {
			case 0:
				q.PrepareLeasesFor(ctx, map[string]int{projectID: 1 + round%12})
				return q.Enqueue(ctx, acceptedRun(job, ""))
			case 1:
				return heldEnqueue(q, job, 1, false)
			case 2:
				q.PrepareLeases(ctx, []string{projectID})
				return heldEnqueue(q, job, 1, false)
			default:
				return q.Enqueue(ctx, acceptedRun(job, ""))
			}
		})
		assert.Equal(t, bucket, runCount(t, projectID),
			"every token of the bucket became one run: none was created and none was lost")
	})

	t.Run("rolled back transactions and large batches never admit more than the bucket", func(t *testing.T) {
		q, job, projectID := newQueue(t)
		drive(t, q, projectID, func(worker, round int) error {
			switch worker % 4 {
			case 0:
				q.PrepareLeasesFor(ctx, map[string]int{projectID: 1 + round%40})
				return heldEnqueue(q, job, 1+round%5, round%3 == 0)
			case 1:
				return heldEnqueue(q, job, 12+round%30, round%2 == 0)
			case 2:
				q.PrepareLeases(ctx, []string{projectID})
				return heldEnqueue(q, job, 3, round%4 == 0)
			default:
				return q.Enqueue(ctx, acceptedRun(job, ""))
			}
		})
		assert.LessOrEqual(t, runCount(t, projectID), bucket,
			"a lease is tokens taken from the row, so the runs of the project are at most the tokens it had")
	})
}

// A group of step ends enqueues the runs that follow all of them in one batch. With the lease
// prepared for the group, the batch takes its tokens from memory and a transaction that locks the
// bucket row for as long as the batch runs does not delay it.
func TestIntegration_PrepareLeasesForLetsAGroupBatchSkipTheBucketRow(t *testing.T) {
	ctx := context.Background()
	mustClean(t, ctx)
	st := mustStore(t)

	projectID := newID()
	job := mustCreateJob(t, ctx, st, projectID)
	bp := queue.NewBackpressure(testDB.Pool, queue.BackpressureConfig{
		DefaultMaxTokens:    1000,
		DefaultRefillPerSec: 0,
		LocalLeaseSize:      10,
	}, true)
	q := queue.NewPgQueQueue(testDB.Pool, queue.NewPostgresRunWriter(testDB.Pool, queue.WithBackpressureController(bp)),
		queue.PgQueConfig{TickInterval: 10 * time.Millisecond, ConsumerName: "preplease-for-" + newID()})
	require.NoError(t, q.PrepareRouteForJob(ctx, job))

	bucket := func() float64 {
		var tokens float64
		require.NoError(t, testDB.Pool.QueryRow(ctx,
			`SELECT tokens FROM project_rate_limits WHERE project_id = $1`, projectID).Scan(&tokens))
		return tokens
	}

	q.PrepareLeasesFor(ctx, map[string]int{projectID: 20})
	require.InDelta(t, 1000-46, bucket(), 0.5, "twenty step ends want 8 + 2 * 19 tokens in the lease")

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
	batch := make([]*domain.JobRun, 40)
	for i := range batch {
		batch[i] = acceptedRun(job, "")
	}
	require.NoError(t, q.EnqueueThrottledBatchInTx(locked, tx, batch), "a prepared lease needs no bucket row")
	require.NoError(t, tx.Commit(ctx))
	for _, hook := range onCommit {
		hook()
	}
	require.NoError(t, blocker.Rollback(ctx))

	assert.InDelta(t, 1000-46, bucket(), 0.5, "forty runs spent forty tokens of the lease and none of the bucket")
}
