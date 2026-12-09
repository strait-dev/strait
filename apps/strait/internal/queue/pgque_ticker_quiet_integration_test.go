//go:build integration

package queue_test

import (
	"context"
	"testing"
	"time"

	"strait/internal/domain"
	"strait/internal/testutil"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestForcedTickSendsNoNotification is the contract of the PgQue ticker: it makes ticks and wakes
// nobody. A NOTIFY wakes every listening backend of the database, and nothing listens on the
// queue channel, so each one cost the database a transaction for every listener.
func TestForcedTickSendsNoNotification(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	mustClean(t, ctx)
	job := mustCreateJob(t, ctx, mustStore(t), testutil.ID("project-ticker-quiet"))
	pq := mustPgQueQueue(t)
	require.NoError(t, pq.PrepareRouteForJob(ctx, job))

	listener, err := pgx.Connect(ctx, testDB.ConnStr)
	require.NoError(t, err)
	t.Cleanup(func() { _ = listener.Close(context.Background()) })
	_, err = listener.Exec(ctx, `LISTEN "pgque_`+httpQueueName()+`"`)
	require.NoError(t, err)

	var before int64
	require.NoError(t, testDB.Pool.QueryRow(ctx, `
		SELECT count(*) FROM pgque.tick t JOIN pgque.queue q ON q.queue_id = t.tick_queue
		WHERE q.queue_name = $1`, httpQueueName()).Scan(&before))
	require.NoError(t, pq.Enqueue(ctx, &domain.JobRun{ID: newID(), JobID: job.ID, ProjectID: job.ProjectID}))
	require.NoError(t, pq.ForceTick(ctx, "http"))
	var after int64
	require.NoError(t, testDB.Pool.QueryRow(ctx, `
		SELECT count(*) FROM pgque.tick t JOIN pgque.queue q ON q.queue_id = t.tick_queue
		WHERE q.queue_name = $1`, httpQueueName()).Scan(&after))
	require.Greater(t, after, before, "the forced tick made a tick")

	waitCtx, waitCancel := context.WithTimeout(ctx, 500*time.Millisecond)
	defer waitCancel()
	notification, err := listener.WaitForNotification(waitCtx)
	assert.Nil(t, notification, "the ticker sent a notification")
	assert.ErrorIs(t, err, context.DeadlineExceeded)
}
