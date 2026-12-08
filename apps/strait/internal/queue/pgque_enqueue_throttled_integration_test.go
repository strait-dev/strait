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
