//go:build integration

package queue_test

import (
	"context"
	"testing"
	"time"

	"github.com/sourcegraph/conc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/testutil"
)

// Every process reads the ready events under one consumer name. A receive that
// waits for another process's receive and ack to commit must then read the
// cursor they left, not fail with "does not see tick".
func TestRunsReceiveWhileASharedConsumerMovesTheCursor(t *testing.T) {
	set := newLimitedRunSet(t, testutil.ID("shared-consumer"))
	ctx := set.ctx
	require.Empty(t, set.claim(t, 1), "the first claim registers the consumer")

	set.enqueue(t, "")
	require.NoError(t, set.q.ForceTick(ctx, "http"))
	second := set.enqueue(t, "")
	require.NoError(t, set.q.ForceTick(ctx, "http"))

	var queueName, consumer string
	require.NoError(t, testDB.Pool.QueryRow(ctx, `
		SELECT r.queue_name, c.co_name
		FROM strait_pgque_routes r
		JOIN pgque.queue q ON q.queue_name = r.queue_name
		JOIN pgque.subscription s ON s.sub_queue = q.queue_id
		JOIN pgque.consumer c ON c.co_id = s.sub_consumer
		WHERE r.route_key = 'http' AND c.co_name LIKE 'limits-%'
		ORDER BY c.co_id DESC LIMIT 1`).Scan(&queueName, &consumer))

	// The other process: it reads the first batch and finishes it, uncommitted.
	other, err := testDB.Pool.Begin(ctx)
	require.NoError(t, err)
	defer func() { _ = other.Rollback(context.WithoutCancel(ctx)) }()
	var batch int64
	require.NoError(t, other.QueryRow(ctx,
		`SELECT batch_id FROM pgque.receive($1, $2, 100) LIMIT 1`, queueName, consumer).Scan(&batch))
	_, err = other.Exec(ctx, `SELECT pgque.ack($1)`, batch)
	require.NoError(t, err)

	var claimed []domain.JobRun
	var claimErr error
	var wg conc.WaitGroup
	wg.Go(func() { claimed, claimErr = set.q.DequeueN(ctx, 10) })
	require.Eventually(t, func() bool {
		var waiting bool
		require.NoError(t, testDB.Pool.QueryRow(ctx, `
			SELECT EXISTS (SELECT 1 FROM pg_stat_activity
			               WHERE datname = current_database() AND wait_event_type = 'Lock' AND query ILIKE '%receive%')`,
		).Scan(&waiting))
		return waiting
	}, 10*time.Second, 10*time.Millisecond, "the claim did not wait for the other process")
	require.NoError(t, other.Commit(ctx))
	wg.Wait()

	require.NoError(t, claimErr, "RUNS-192 a shared consumer's cursor moving is not an error")
	assert.Equal(t, []string{second}, claimedIDs(claimed), "the claim reads the batch after the one finished")
}
