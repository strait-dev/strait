//go:build integration

package workers

import (
	"context"
	"sync/atomic"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/pubsub"
	"strait/internal/store"
	"strait/internal/testutil"
	workerv1 "strait/internal/workers/proto/workerv1"
)

// countingPublisher counts the round trips a publisher makes to Redis.
type countingPublisher struct {
	pubsub.Publisher
	roundTrips atomic.Int64
}

func (c *countingPublisher) Publish(ctx context.Context, channel string, data []byte) error {
	c.roundTrips.Add(1)
	return c.Publisher.Publish(ctx, channel, data)
}

func (c *countingPublisher) PublishBatch(ctx context.Context, messages []pubsub.PubSubMessage) error {
	c.roundTrips.Add(1)
	return c.Publisher.PublishBatch(ctx, messages)
}

// BenchmarkLogLine measures how long one log line of an assigned run holds the
// receive loop. At 1000 lines a second, stall-ms/s is the share of each second
// the loop spends on log lines instead of reading results and heartbeats.
func BenchmarkLogLine(b *testing.B) {
	ctx := context.Background()
	require.NoError(b, grpcTestEnv.Clean(ctx))

	counter := &testutil.RoundTrips{}
	pool, err := grpcTestEnv.DB.TracedPool(ctx, counter)
	require.NoError(b, err)
	b.Cleanup(pool.Close)

	projectID := testutil.ID("logline-bench")
	runID := uuid.Must(uuid.NewV7()).String()
	registry := NewConnectionRegistry()
	worker := makeWorker("logline-worker", projectID, testutil.ID("logline-key"), []string{"default"}, 4)
	require.NoError(b, registry.Register(worker))
	queries := store.New(grpcTestEnv.DB.Pool)
	require.NoError(b, queries.RegisterWorker(ctx, workerRow(*worker, "")))
	require.NoError(b, queries.CreateWorkerTask(ctx, &domain.WorkerTask{
		ID: uuid.Must(uuid.NewV7()).String(), WorkerID: worker.WorkerID, RunID: runID,
		ProjectID: projectID, Attempt: 1, Status: domain.WorkerTaskStatusAssigned,
	}))

	publisher := &countingPublisher{Publisher: pubsub.NewRedisPublisher(grpcTestEnv.Redis.Client)}
	svc := &workerService{
		queries:        store.New(pool),
		pub:            publisher,
		registry:       registry,
		resultChannels: NewResultChannelRegistry(),
	}
	// The run is on the stream and lines are batched, as after a dispatch.
	registry.runsOf(projectID, worker.WorkerID).add(runID, "assignment")
	svc.logs = newLogPublisher(publisher, logPublishQueue)
	stop := runLogPublisher(b, svc.logs)
	b.Cleanup(stop)
	line := &workerv1.LogLine{RunId: runID, Level: "info", Message: "processed one record of the batch"}
	counter.Reset()

	b.ReportAllocs()
	lines := 0
	for b.Loop() {
		require.NoError(b, svc.handleLogLine(ctx, worker.WorkerID, projectID, line))
		// Keep the queue from filling, so no line is dropped and every one
		// counts. The wait is not time the receive loop would spend.
		if lines++; lines%1000 == 0 {
			b.StopTimer()
			svc.logs.drain(ctx, grpcWorkerLogChannel(runID))
			b.StartTimer()
		}
	}
	svc.logs.drain(ctx, grpcWorkerLogChannel(runID))

	perLine := b.Elapsed().Seconds() / float64(b.N)
	b.ReportMetric(perLine*1000*1000, "stall-ms/s")
	counter.Report(b, b.N)
	b.ReportMetric(float64(publisher.roundTrips.Load())/float64(b.N), "redis-rt/op")
}
