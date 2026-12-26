//go:build integration

package worker_test

import (
	"context"
	"fmt"
	"net"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"strait/internal/config"
	"strait/internal/crypto"
	"strait/internal/domain"
	"strait/internal/pubsub"
	"strait/internal/store"
	"strait/internal/testutil"
	"strait/internal/testutil/tasks"
	"strait/internal/worker"
	"strait/internal/workers"
	workerv1 "strait/internal/workers/proto/workerv1"
)

// connectWorker opens a worker stream and registers on it.
func connectWorker(t *testing.T, ctx context.Context, client workerv1.WorkerServiceClient, workerID string) workerv1.WorkerService_StreamTasksClient {
	t.Helper()
	stream, err := client.StreamTasks(ctx)
	require.NoError(t, err)
	require.NoError(t, stream.Send(&workerv1.WorkerMessage{Payload: &workerv1.WorkerMessage_Registration{
		Registration: &workerv1.WorkerRegistration{
			ProtocolVersion: "1.0", WorkerId: workerID, Name: workerID, Hostname: "host", SdkVersion: "1.0.0", SdkLanguage: "go",
			Queues: []string{"default"}, SlotsTotal: 1, SlotsAvailable: 1,
		},
	}}))
	return stream
}

// nextAssignment reads the stream until it carries a call.
func nextAssignment(t *testing.T, stream workerv1.WorkerService_StreamTasksClient) *workerv1.TaskAssignment {
	t.Helper()
	for {
		msg, err := stream.Recv()
		require.NoError(t, err)
		if a := msg.GetTaskAssignment(); a != nil {
			return a
		}
	}
}

func TestIntegration_MissedHeartbeats(t *testing.T) {
	t.Run("SDK-077 a worker that only stops its heartbeats loses the attempt, and the retry has the same idempotency key", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		env := mustEnv(t)
		mustCleanEnv(t, ctx)
		st, q := store.New(env.DB.Pool), newWorkerQueue(t, env)
		projectID := testutil.ID("project-missed-heartbeats")
		job := mustCreateWorkerModeJob(t, ctx, st, projectID)
		const rawKey = "strait_missedHeartbeatsKey0123456789"
		hash := crypto.HashAPIKey(rawKey)
		require.NoError(t, st.CreateAPIKey(ctx, &domain.APIKey{
			ID: newID(), ProjectID: projectID, Name: "workers", KeyHash: hash, KeyPrefix: "strait",
			Scopes: []string{domain.PermissionWorkersConnect},
		}))

		listener, err := (&net.ListenConfig{}).Listen(ctx, "tcp", "127.0.0.1:0")
		require.NoError(t, err)
		port := listener.Addr().(*net.TCPAddr).Port //nolint:forcetypeassert // a tcp listener has a tcp address
		require.NoError(t, listener.Close())
		publisher := pubsub.NewRedisPublisher(redis.NewClient(env.Redis.Options()))
		t.Cleanup(func() { _ = publisher.Close() })
		const heartbeatTimeout = time.Second
		plane, err := workers.NewServer(&config.Config{
			GRPCEnabled: true, GRPCBindAddr: "127.0.0.1", GRPCPort: port, GRPCAllowPlaintext: true, JWTSigningKey: integrationRunTokenKey,
			GRPCKeepaliveTime: 30 * time.Second, GRPCKeepaliveTimeout: 10 * time.Second,
			WorkerHeartbeatTimeout: heartbeatTimeout, WorkerDisconnectSweepInterval: 100 * time.Millisecond,
			WorkerDBSyncInterval: 100 * time.Millisecond,
		}, st, publisher, workers.WithReadyRunEnqueuer(q))
		require.NoError(t, err)
		pool := worker.NewPool(2)
		engine := worker.NewExecutor(worker.ExecutorConfig{
			Pool: pool, Queue: q, Store: st, TxPool: env.DB.Pool, HTTPClient: loopbackHTTPClient(),
			PollInterval: 50 * time.Millisecond, HeartbeatInterval: 100 * time.Millisecond, WebhookMaxAttempts: 1, MaxDequeueBatchSize: 1,
			JWTSigningKey: integrationRunTokenKey, QueueSnapshotter: plane.Registry(), WorkerDispatcher: plane.WorkerDispatcher(integrationRunTokenKey),
		})
		plane.SetRunResultFinalizer(engine)
		running, stop := context.WithCancel(context.Background())
		processes := tasks.New(t)
		processes.Go(func() { assert.NoError(t, plane.Serve(running)) })
		processes.Go(func() { engine.Run(running) })
		t.Cleanup(func() {
			stop()
			processes.Wait()
			engine.CloseCache()
			_ = pool.Shutdown(context.Background())
		})

		conn, err := grpc.NewClient(fmt.Sprintf("127.0.0.1:%d", port), grpc.WithTransportCredentials(insecure.NewCredentials()),
			grpc.WithDefaultCallOptions(grpc.WaitForReady(true)))
		require.NoError(t, err)
		t.Cleanup(func() { _ = conn.Close() })
		client := workerv1.NewWorkerServiceClient(conn)
		streams := metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+rawKey)

		silent := connectWorker(t, streams, client, "silent")
		run := &domain.JobRun{ID: newID(), JobID: job.ID, ProjectID: projectID, ExecutionMode: domain.ExecutionModeWorker, QueueName: job.Queue}
		require.NoError(t, q.Enqueue(ctx, run))
		first := nextAssignment(t, silent)
		received := time.Now()

		// The connection stays up and the worker keeps reading; it only sends nothing more.
		var ended error
		for ended == nil {
			_, ended = silent.Recv()
		}
		assert.Equal(t, codes.DeadlineExceeded, status.Code(ended), "the gateway ends the stream, not the worker: %v", ended)
		assert.GreaterOrEqual(t, time.Since(received), heartbeatTimeout/2)

		healthy := connectWorker(t, streams, client, "healthy")
		second := nextAssignment(t, healthy)
		assert.Equal(t, first.GetRunId(), second.GetRunId())
		assert.Equal(t, first.GetAttempt()+1, second.GetAttempt())
		assert.NotEmpty(t, first.GetIdempotencyKey())
		assert.Equal(t, first.GetIdempotencyKey(), second.GetIdempotencyKey())
		assert.NotEqual(t, first.GetAssignmentId(), second.GetAssignmentId())

		require.NoError(t, healthy.Send(&workerv1.WorkerMessage{Payload: &workerv1.WorkerMessage_TaskResult{TaskResult: &workerv1.TaskResult{
			RunId: second.GetRunId(), AssignmentId: second.GetAssignmentId(), Attempt: second.GetAttempt(),
			ClaimGeneration: second.GetClaimGeneration(), Status: "success", OutputJson: []byte(`{"ok":true}`),
		}}}))
		require.Eventually(t, func() bool {
			got, err := st.GetRun(ctx, run.ID)
			return err == nil && got.Status == domain.RunStateCompleted && got.Attempt == 2
		}, 10*time.Second, 20*time.Millisecond)
	})
}
