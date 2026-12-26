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

// BenchmarkClaim claims one PgQue batch of 100 ready runs.
func BenchmarkClaim(b *testing.B) {
	const size = 100
	ctx := context.Background()
	require.NoError(b, testDB.CleanTables(ctx))
	projectID := testutil.ID("claim-bench-project")
	job := testutil.MustCreateJob(b, ctx, store.New(testDB.Pool), &testutil.JobOpts{ProjectID: &projectID})

	counter := &testutil.RoundTrips{}
	pool, err := testDB.TracedPool(ctx, counter)
	require.NoError(b, err)
	b.Cleanup(pool.Close)
	config := queue.PgQueConfig{TickInterval: 10 * time.Millisecond, ConsumerName: "claim-bench-" + newID(), ReceiveWindow: size}
	producer := queue.NewPgQueQueue(testDB.Pool, queue.NewPostgresRunWriter(testDB.Pool), config)
	consumer := queue.NewPgQueQueue(pool, queue.NewPostgresRunWriter(pool), config)

	ready := func() {
		for range size {
			require.NoError(b, producer.Enqueue(ctx, &domain.JobRun{ID: newID(), JobID: job.ID, ProjectID: projectID, Priority: 1}))
		}
		require.NoError(b, producer.ForceTick(ctx, "http"))
	}
	claim := func() {
		claimed, err := consumer.DequeueN(ctx, size)
		require.NoError(b, err)
		require.Len(b, claimed, size)
	}

	// The first claim registers the consumer and caches the route.
	_, err = consumer.DequeueN(ctx, size)
	require.NoError(b, err)
	ready()
	claim()
	counter.Reset()
	b.ReportAllocs()
	for b.Loop() {
		b.StopTimer()
		ready()
		b.StartTimer()
		claim()
	}
	counter.Report(b, b.N)
}
