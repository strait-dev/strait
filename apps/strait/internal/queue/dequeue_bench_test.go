//go:build integration

package queue_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/queue"
	"strait/internal/store"
	"strait/internal/testutil"
)

// BenchmarkLimitBoundCycle is one turn of the only slot of a job with 1000 runs
// waiting behind it: the ready events due by then are delivered and polled while
// the slot is taken, the running run completes, and the next one is claimed. A
// new run is enqueued after each turn, off the clock, so the backlog stays 1000.
//
// returned/op is the number of ready events handed back to PgQue for a later
// delivery, which at steady state is the redelivery load of the backlog.
func BenchmarkLimitBoundCycle(b *testing.B) {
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
	finisher := store.New(pool)

	enqueue := func() {
		require.NoError(b, producer.Enqueue(ctx, &domain.JobRun{ID: newID(), JobID: job.ID, ProjectID: projectID, Priority: 1}))
	}
	// The first run takes the job's only slot.
	_, err = consumer.DequeueN(ctx, 1)
	require.NoError(b, err)
	enqueue()
	require.NoError(b, producer.ForceTick(ctx, "http"))
	claimed, err := consumer.DequeueN(ctx, 1)
	require.NoError(b, err)
	require.Len(b, claimed, 1)
	running := claimed[0]

	for range backlog {
		enqueue()
	}
	// An event that is returned often enough goes to the dead letter table,
	// which would empty the backlog after a few iterations.
	_, err = testDB.Pool.Exec(ctx, `
		SELECT pgque.set_queue_config(queue_name, 'max_retries', '1000000') FROM pgque.queue`)
	require.NoError(b, err)

	var returned int64
	deliver := func() {
		b.StopTimer()
		var n int64
		require.NoError(b, testDB.Pool.QueryRow(ctx, `SELECT count(*) FROM pgque.retry_queue`).Scan(&n))
		returned += n
		for {
			var moved int
			require.NoError(b, testDB.Pool.QueryRow(ctx, `SELECT pgque.maint_retry_events()`).Scan(&moved))
			if moved == 0 {
				break
			}
		}
		require.NoError(b, producer.ForceTick(ctx, "http"))
		b.StartTimer()
	}
	poll := func() []domain.JobRun {
		claimed, err := consumer.DequeueN(ctx, 10)
		require.NoError(b, err)
		return claimed
	}
	turn := func() {
		deliver()
		require.Empty(b, poll())
		require.NoError(b, finisher.UpdateRunStatus(ctx, running.ID, running.Status, domain.RunStateCompleted,
			map[string]any{"finished_at": time.Now().UTC()}))
		deliver()
		// The claim is made from the batch that holds the freed run, which may
		// not be the first one read.
		var next []domain.JobRun
		for range 5 {
			if next = poll(); len(next) > 0 {
				break
			}
		}
		require.Len(b, next, 1)
		running = next[0]
		b.StopTimer()
		enqueue()
		b.StartTimer()
	}

	// The first turns settle the backlog into its steady state.
	for range 3 {
		turn()
	}
	counter.Reset()
	returned = 0
	b.ReportAllocs()
	for b.Loop() {
		turn()
	}
	b.StopTimer()
	counter.Report(b, b.N)
	b.ReportMetric(float64(returned)/float64(b.N), "returned/op")
}
