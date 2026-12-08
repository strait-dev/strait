//go:build integration

package queue_test

import (
	"context"
	"testing"
	"time"

	"strait/internal/domain"
	"strait/internal/queue"
	"strait/internal/testutil"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A caller that enqueues on its own transaction under DeferRouteSetup must never
// wait for a second connection: a cold route is reported, and a warm one is used
// through the transaction alone.
func TestEnqueueThrottledBatchInTxUsesOnlyItsTransaction(t *testing.T) {
	for name, mode := range map[string]domain.ExecutionMode{
		"PIPE-089 a batch of http runs is enqueued on one connection":   domain.ExecutionModeHTTP,
		"PIPE-089 a batch of worker runs is enqueued on one connection": domain.ExecutionModeWorker,
	} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			mustClean(t, ctx)
			projectID := testutil.ID("project-one-conn-" + newID())
			job := mustCreateJob(t, ctx, mustStore(t), projectID)
			config := testDB.Pool.Config().Copy()
			config.MaxConns, config.MinConns = 1, 0
			pool, err := pgxpool.NewWithConfig(ctx, config)
			require.NoError(t, err)
			t.Cleanup(pool.Close)
			q := queue.NewPgQueQueue(pool, queue.NewPostgresRunWriter(pool), queue.PgQueConfig{ConsumerName: "one-conn"})
			enqueue := func() error {
				tx, err := pool.Begin(ctx)
				require.NoError(t, err)
				defer func() { _ = tx.Rollback(ctx) }()
				runs := []*domain.JobRun{
					{ID: newID(), JobID: job.ID, ProjectID: projectID, ExecutionMode: mode},
					{ID: newID(), JobID: job.ID, ProjectID: projectID, ExecutionMode: mode},
				}
				if err := q.EnqueueThrottledBatchInTx(queue.DeferRouteSetup(ctx), tx, runs); err != nil {
					return err
				}
				return tx.Commit(ctx)
			}

			err = enqueue()
			var cold *queue.UnpreparedRoutesError
			require.ErrorAs(t, err, &cold)
			require.NoError(t, q.PrepareRoutes(ctx, cold.RouteKeys))
			require.NoError(t, enqueue())

			var runs int
			require.NoError(t, testDB.Pool.QueryRow(ctx, `SELECT count(*) FROM runs WHERE project_id = $1`, projectID).Scan(&runs))
			assert.Equal(t, 2, runs, "the attempt on a cold route leaves no run")
		})
	}
}

// A batch takes its tokens from the project's bucket together: a bucket that holds fewer than the
// batch needs refuses the whole batch and keeps its tokens, and one that holds enough gives exactly
// the batch's size.
func TestEnqueueThrottledBatchInTxTakesItsTokensTogether(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	mustClean(t, ctx)
	projectID := testutil.ID("project-batch-tokens-" + newID())
	job := mustCreateJob(t, ctx, mustStore(t), projectID)
	bucket := queue.NewBackpressure(testDB.Pool, queue.BackpressureConfig{
		DefaultMaxTokens: 1000, DefaultRefillPerSec: 0, LocalLeaseSize: 32,
	}, true)
	q := queue.NewPgQueQueue(testDB.Pool, queue.NewPostgresRunWriter(testDB.Pool, queue.WithBackpressureController(bucket)),
		queue.PgQueConfig{ConsumerName: "batch-tokens"})
	require.NoError(t, q.PrepareRouteForJob(ctx, job))
	_, err := testDB.Pool.Exec(ctx, `
		INSERT INTO project_rate_limits (project_id, tokens, max_tokens, refill_per_sec, last_refill_at, updated_at)
		VALUES ($1, 5, 5, 0, now(), now())`, projectID)
	require.NoError(t, err)

	enqueue := func(n int) error {
		tx, err := testDB.Pool.Begin(ctx)
		require.NoError(t, err)
		defer func() { _ = tx.Rollback(ctx) }()
		runs := make([]*domain.JobRun, n)
		for i := range runs {
			runs[i] = &domain.JobRun{ID: newID(), JobID: job.ID, ProjectID: projectID, ExecutionMode: domain.ExecutionModeHTTP}
		}
		if err := q.EnqueueThrottledBatchInTx(queue.DeferRouteSetup(ctx), tx, runs); err != nil {
			return err
		}
		return tx.Commit(ctx)
	}
	state := func() (tokens, runs int) {
		require.NoError(t, testDB.Pool.QueryRow(ctx, `SELECT tokens FROM project_rate_limits WHERE project_id = $1`, projectID).Scan(&tokens))
		require.NoError(t, testDB.Pool.QueryRow(ctx, `SELECT count(*)::int FROM runs WHERE project_id = $1`, projectID).Scan(&runs))
		return tokens, runs
	}

	t.Run("DUR-321 a batch the bucket cannot hold is refused whole and takes no token", func(t *testing.T) {
		require.ErrorIs(t, enqueue(6), queue.ErrEnqueueThrottled)

		tokens, runs := state()
		assert.Equal(t, 5, tokens)
		assert.Zero(t, runs)
	})

	t.Run("DUR-321 a batch the bucket holds takes exactly its size", func(t *testing.T) {
		require.NoError(t, enqueue(5))

		tokens, runs := state()
		assert.Zero(t, tokens)
		assert.Equal(t, 5, runs)
		require.ErrorIs(t, enqueue(2), queue.ErrEnqueueThrottled, "an empty bucket admits nothing")
	})
}
