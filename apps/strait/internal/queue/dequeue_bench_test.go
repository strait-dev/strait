//go:build integration

package queue_test

import (
	"context"
	"testing"
	"time"

	"strait/internal/domain"
	"strait/internal/queue"
	"strait/internal/store"
	"strait/internal/testutil"

	"github.com/stretchr/testify/require"
)

// BenchmarkDequeueLimitBound dequeues one PgQue batch of ready events whose job
// is at its concurrency limit, so the batch yields no claim and every event is
// returned for later. Redelivery between iterations is not timed or counted.
func BenchmarkDequeueLimitBound(b *testing.B) {
	const backlog = 1000
	ctx := context.Background()
	require.NoError(b, testDB.CleanTables(ctx))
	projectID := testutil.ID("limit-bound-project")
	job := testutil.MustCreateJob(b, ctx, store.New(testDB.Pool), &testutil.JobOpts{ProjectID: &projectID})
	_, err := testDB.Pool.Exec(ctx, `UPDATE jobs SET max_concurrency = 1 WHERE id = $1`, job.ID)
	require.NoError(b, err)

	counter := &testutil.RoundTrips{}
	pool, err := testDB.TracedPool(ctx, counter)
	require.NoError(b, err)
	b.Cleanup(pool.Close)
	config := queue.PgQueConfig{
		ConsumerName: "limit-bound-" + newID(),
		// The benchmark ticks itself, so a dequeue adds none of its own after
		// the first.
		TickInterval:  time.Hour,
		NackDelay:     time.Millisecond,
		ReceiveWindow: backlog,
	}
	producer := queue.NewPgQueQueue(testDB.Pool, queue.NewPostgresRunWriter(testDB.Pool), config)
	consumer := queue.NewPgQueQueue(pool, queue.NewPostgresRunWriter(pool), config)

	newRun := func() *domain.JobRun {
		return &domain.JobRun{ID: newID(), JobID: job.ID, ProjectID: projectID, Priority: 1}
	}
	// The first run takes the job's only slot.
	_, err = consumer.DequeueN(ctx, 1)
	require.NoError(b, err)
	require.NoError(b, producer.Enqueue(ctx, newRun()))
	require.NoError(b, producer.ForceTick(ctx, "http"))
	claimed, err := consumer.DequeueN(ctx, 1)
	require.NoError(b, err)
	require.Len(b, claimed, 1)

	for range backlog {
		require.NoError(b, producer.Enqueue(ctx, newRun()))
	}
	// An event that is returned often enough goes to the dead letter table,
	// which would empty the backlog after a few iterations.
	_, err = testDB.Pool.Exec(ctx, `
		SELECT pgque.set_queue_config(queue_name, 'max_retries', '1000000') FROM pgque.queue`)
	require.NoError(b, err)

	returned := func() int {
		var n int
		require.NoError(b, testDB.Pool.QueryRow(ctx, `SELECT count(*) FROM pgque.retry_queue`).Scan(&n))
		return n
	}
	redeliver := func() {
		for {
			var moved int
			require.NoError(b, testDB.Pool.QueryRow(ctx, `SELECT pgque.maint_retry_events()`).Scan(&moved))
			if moved == 0 {
				break
			}
		}
		require.NoError(b, producer.ForceTick(ctx, "http"))
	}
	dequeue := func() {
		claimed, err := consumer.DequeueN(ctx, 10)
		require.NoError(b, err)
		require.Empty(b, claimed)
	}

	require.NoError(b, producer.ForceTick(ctx, "http"))
	dequeue()
	require.Equal(b, backlog, returned())

	counter.Reset()
	b.ReportAllocs()
	for b.Loop() {
		b.StopTimer()
		redeliver()
		b.StartTimer()
		dequeue()
	}
	b.StopTimer()
	counter.Report(b, b.N)
	require.Equal(b, backlog, returned(), "the last iteration returned the whole backlog")
}
