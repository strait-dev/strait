package workers

import (
	"context"
	"fmt"
	"runtime"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"strait/internal/testutil/tasks"
	workerv1 "strait/internal/workers/proto/workerv1"
)

// idleStreams serves worker streams with every goroutine a registered stream has, and without the
// registration, which needs a database.
type idleStreams struct {
	workerv1.UnimplementedWorkerServiceServer

	svc    *workerService
	opened chan struct{}
}

func (s *idleStreams) StreamTasks(stream workerv1.WorkerService_StreamTasksServer) error {
	ctx := stream.Context()
	revoke, err := s.svc.pub.Subscribe(ctx, "revoke")
	if err != nil {
		return err
	}
	expire, err := s.svc.pub.Subscribe(ctx, "expire")
	if err != nil {
		return err
	}
	var closeSub bool
	loops := newStreamLoops(ctx)
	defer loops.release(ctx)
	s.opened <- struct{}{}
	return s.svc.runWorkerStreamLoops(workerStreamLoopConfig{
		loops:       loops,
		handlerGate: &streamHandlerGate{},
		ctx:         ctx,
		stream:      stream,
		registered: registeredWorkerStream{
			worker: &ConnectedWorker{revokeCh: make(chan struct{})},
			sendCh: make(chan *workerv1.ServerMessage, sendQueueSize),
		},
		registration:                &workerv1.WorkerRegistration{WorkerId: "worker"},
		projectID:                   "project",
		apiKeyID:                    "key",
		revokeKeySub:                revoke,
		expireKeySub:                expire,
		closeRevokeSubOnEarlyReturn: &closeSub,
		closeExpireSubOnEarlyReturn: &closeSub,
	})
}

// BenchmarkIdleWorkerStream is what one open stream costs while nothing happens on it: a gateway
// holds 10,000. The bytes count both ends of the stream, over a connection for each 100 streams.
func BenchmarkIdleWorkerStream(b *testing.B) {
	const streams = 5_000
	for b.Loop() {
		goroutines, heap, stack := measureIdleStreams(b, streams)
		b.ReportMetric(goroutines, "goroutines/stream")
		b.ReportMetric(heap, "heap-B/stream")
		b.ReportMetric(stack, "stack-B/stream")
	}
}

func measureIdleStreams(b *testing.B, streams int) (goroutines, heap, stack float64) {
	b.Helper()
	const streamsPerConn = 100
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	listener, dial := memoryListener()
	server := grpc.NewServer()
	svc := &idleStreams{svc: &workerService{pub: noopPub{}, registry: NewConnectionRegistry()}, opened: make(chan struct{})}
	workerv1.RegisterWorkerServiceServer(server, svc)
	served := tasks.New(b)
	served.Go(func() { _ = server.Serve(listener) })
	defer served.Wait()
	defer server.Stop()

	clients := make([]workerv1.WorkerServiceClient, streams/streamsPerConn)
	for i := range clients {
		conn, err := grpc.NewClient(fmt.Sprintf("passthrough:///%d", i), grpc.WithTransportCredentials(insecure.NewCredentials()), dial)
		require.NoError(b, err)
		b.Cleanup(func() { _ = conn.Close() })
		clients[i] = workerv1.NewWorkerServiceClient(conn)
	}

	before := settledMemory()
	goroutinesBefore := runtime.NumGoroutine()
	for i := range streams {
		_, err := clients[i%len(clients)].StreamTasks(ctx)
		require.NoError(b, err)
		<-svc.opened
	}
	after := settledMemory()
	per := func(after, before uint64) float64 { return (float64(after) - float64(before)) / float64(streams) }
	return float64(runtime.NumGoroutine()-goroutinesBefore) / float64(streams),
		per(after.HeapAlloc, before.HeapAlloc), per(after.StackInuse, before.StackInuse)
}

// settledMemory reads the memory once the goroutines that were just started have reached their wait
// and what they left is collected.
func settledMemory() runtime.MemStats {
	time.Sleep(500 * time.Millisecond)
	runtime.GC()
	runtime.GC()
	var stats runtime.MemStats
	runtime.ReadMemStats(&stats)
	return stats
}
