//go:build integration

package queue_test

import (
	"context"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/queue"
	"strait/internal/testutil"
)

// The ready event of a workflow run that a transaction of the store queued, by a resume or a release of held runs, is
// sent under DeferRouteSetup, as a pipeline transition sends those of its job runs: on a cold route the announcer
// answers at once with the routes to set up, and takes no second connection, which a pool of one would never give.
func TestWorkflowQueuedAnnouncerNeverWaitsForARoute(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	config := testDB.Pool.Config().Copy()
	config.MaxConns, config.MinConns = 1, 0
	pool, err := pgxpool.NewWithConfig(ctx, config)
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	q := queue.NewPgQueQueue(pool, queue.NewPostgresRunWriter(pool), queue.PgQueConfig{ConsumerName: "workflow-cold-route"})

	tx, err := pool.Begin(ctx)
	require.NoError(t, err)
	defer func() { _ = tx.Rollback(ctx) }()
	run := &domain.JobRun{
		Kind: domain.RunKindWorkflow, ID: newID(), ProjectID: testutil.ID("project-wf-route-" + newID()),
		Status: domain.RunStateQueued, ExecutionMode: domain.ExecutionModeHTTP,
	}
	started := time.Now()
	err = q.WorkflowQueued().AnnounceQueuedInTx(ctx, tx, []*domain.JobRun{run})
	elapsed := time.Since(started)

	var cold *queue.UnpreparedRoutesError
	require.ErrorAs(t, err, &cold)
	assert.Equal(t, cold.RouteKeys, cold.UnpreparedRouteKeys())
	assert.Less(t, elapsed, 500*time.Millisecond, "the announcer waited for a connection the transaction holds")
}
