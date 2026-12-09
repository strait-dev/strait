//go:build integration

package grpc

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"runtime/pprof"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	workerv1 "strait/internal/api/grpc/proto/workerv1"
	"strait/internal/domain"
	"strait/internal/pubsub"
	"strait/internal/store"
	"strait/internal/testutil"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
)

const (
	planeStreamsPerProject = 1_000
	planeClientConns       = 50
	planeLogLinesPerTask   = 20
	planeHeartbeatEvery    = 10 * time.Second
	planeJWTKey            = "worker-plane-bench-signing-key-0123456789"
)

// BenchmarkWorkerPlane connects workers over loopback gRPC to a real server with its own
// PostgreSQL and Redis, then dispatches runs to them and has each worker send log lines and a
// result back. One op is one run handed to a worker and answered: the dispatch, the assignment
// on the stream, planeLogLinesPerTask log lines, the result, and everything those write.
//
// Heap per stream counts the server side of a stream and the simulated worker together.
func BenchmarkWorkerPlane(b *testing.B) {
	for _, streams := range []int{1_000, 10_000} {
		b.Run(fmt.Sprintf("streams=%d", streams), func(b *testing.B) {
			benchmarkWorkerPlane(b, streams)
		})
	}
}

type planeProject struct {
	id     string
	rawKey string
	job    *domain.Job
}

// profileWindow writes a CPU profile of the code between the call and the returned stop to
// <STRAIT_PLANE_PROFILE_DIR>/<name>.cpu, so the connect storm and the dispatch window each get
// their own profile. It does nothing when the variable is unset, and it cannot run together with
// go test -cpuprofile.
func profileWindow(b *testing.B, name string) func() {
	b.Helper()
	dir := os.Getenv("STRAIT_PLANE_PROFILE_DIR")
	if dir == "" {
		return func() {}
	}
	f, err := os.Create(filepath.Join(dir, name+".cpu"))
	require.NoError(b, err)
	require.NoError(b, pprof.StartCPUProfile(f))
	return func() {
		pprof.StopCPUProfile()
		_ = f.Close()
	}
}

// connectConcurrency is how many streams connect at once: STRAIT_PLANE_CONNECT_CONCURRENCY, or 64.
// A restart sends every worker at the same time, so a storm is run with a few hundred.
func connectConcurrency() int {
	if n, err := strconv.Atoi(os.Getenv("STRAIT_PLANE_CONNECT_CONCURRENCY")); err == nil && n > 0 {
		return n
	}
	return 64
}

func heapInUse() uint64 {
	runtime.GC()
	var stats runtime.MemStats
	runtime.ReadMemStats(&stats)
	return stats.HeapAlloc
}

func benchmarkWorkerPlane(b *testing.B, streams int) {
	b.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	b.Cleanup(cancel)
	require.NoError(b, grpcTestEnv.Clean(ctx))

	dbTrips := &testutil.RoundTrips{}
	pool, err := grpcTestEnv.DB.TracedPool(ctx, dbTrips)
	require.NoError(b, err)
	b.Cleanup(pool.Close)
	queries := store.New(pool)
	seed := store.New(grpcTestEnv.DB.Pool)

	projects := make([]*planeProject, 0, streams/planeStreamsPerProject+1)
	for p := 0; len(projects) < (streams+planeStreamsPerProject-1)/planeStreamsPerProject; p++ {
		id := testutil.ID(fmt.Sprintf("plane-project-%d-%d", streams, p))
		rawKey := fmt.Sprintf("strait_planeBenchKey%08d%08d", streams, p)
		require.NoError(b, seed.CreateProject(ctx, &domain.Project{ID: id, OrgID: "org-" + id, Name: id}))
		require.NoError(b, seed.CreateAPIKey(ctx, &domain.APIKey{
			ID: testutil.ID(fmt.Sprintf("plane-key-%d-%d", streams, p)), ProjectID: id, Name: "worker-key",
			KeyHash: hashGRPCAPIKey(rawKey), KeyPrefix: "strait", Scopes: []string{"*"},
		}))
		projects = append(projects, &planeProject{id: id, rawKey: rawKey, job: &domain.Job{
			ID: uuid.Must(uuid.NewV7()).String(), ProjectID: id, Slug: "plane-bench", Queue: "default", TimeoutSecs: 60,
		}})
	}

	// The publisher owns a pubsub connection that only closing it ends, and closing it closes its
	// client, so it gets a client of its own.
	publisherClient := redis.NewClient(grpcTestEnv.Redis.Client.Options())
	publisher := pubsub.NewRedisPublisher(publisherClient)
	b.Cleanup(func() { _ = publisher.Close() })
	redisTrips := &countingPublisher{Publisher: publisher}
	srv, err := NewServer(testConfig(), queries, redisTrips, WithAPIKeyCache(grpcTestEnv.Redis.Client, time.Minute))
	require.NoError(b, err)
	// The stream quotas are not what this benchmark measures; a project here holds more streams
	// than the defaults allow.
	srv.registry.maxStreamsPerProject, srv.registry.maxStreamsPerAPIKey = 0, 0
	var loops sync.WaitGroup
	loops.Add(2)
	go func() { defer loops.Done(); srv.liveness.run(ctx) }()
	go func() { defer loops.Done(); srv.logs.run(ctx) }()
	// STRAIT_PLANE_AUDIT_GROUP=off leaves the group commit of lifecycle audit events stopped, so
	// every connect appends its own entry, as before the group commit existed.
	if os.Getenv("STRAIT_PLANE_AUDIT_GROUP") != "off" {
		loops.Add(1)
		go func() { defer loops.Done(); srv.audit.run(ctx) }()
	}
	lc := net.ListenConfig{}
	ln, err := lc.Listen(ctx, "tcp", "127.0.0.1:0")
	require.NoError(b, err)
	var served sync.WaitGroup
	served.Add(1)
	go func() { defer served.Done(); _ = srv.gs.Serve(ln) }()

	conns := make([]*grpc.ClientConn, planeClientConns)
	for i := range conns {
		conns[i], err = grpc.NewClient(ln.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
		require.NoError(b, err)
	}
	workersDone := &sync.WaitGroup{}
	b.Cleanup(func() {
		cancel()
		workersDone.Wait()
		for _, conn := range conns {
			_ = conn.Close()
		}
		srv.gs.Stop()
		served.Wait()
		loops.Wait()
	})

	goroutinesBefore, heapBefore := runtime.NumGoroutine(), heapInUse()
	stopConnectProfile := profileWindow(b, fmt.Sprintf("connect-%d", streams))
	connectStart := time.Now()
	var connectErrors atomic.Int64
	var connectMu sync.Mutex
	connectLatencies := make([]time.Duration, 0, streams)
	var firstConnectError atomic.Value
	slots := make(chan struct{}, connectConcurrency())
	var connecting sync.WaitGroup
	for i := range streams {
		slots <- struct{}{}
		connecting.Add(1)
		go func() {
			defer connecting.Done()
			defer func() { <-slots }()
			project := projects[i/planeStreamsPerProject]
			began := time.Now()
			if err := startPlaneWorker(ctx, workersDone, conns[i%planeClientConns], project, fmt.Sprintf("plane-worker-%d-%d", streams, i)); err != nil {
				connectErrors.Add(1)
				firstConnectError.CompareAndSwap(nil, err.Error())
				return
			}
			connectMu.Lock()
			connectLatencies = append(connectLatencies, time.Since(began))
			connectMu.Unlock()
		}()
	}
	connecting.Wait()
	require.Zero(b, connectErrors.Load(), "worker streams that did not register: %v", firstConnectError.Load())
	connectTime := time.Since(connectStart)
	stopConnectProfile()
	require.Eventually(b, func() bool { return len(srv.registry.Snapshot()) == streams }, 60*time.Second, 100*time.Millisecond)
	heapAfter, goroutinesAfter := heapInUse(), runtime.NumGoroutine()

	dispatcher := srv.WorkerDispatcher(planeJWTKey)
	var (
		latencyMu sync.Mutex
		latencies []time.Duration
		picked    atomic.Int64
	)
	dbTrips.Reset()
	redisTrips.roundTrips.Store(0)
	b.SetParallelism(64)
	b.ReportAllocs()
	stopDispatchProfile := profileWindow(b, fmt.Sprintf("dispatch-%d", streams))
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		local := make([]time.Duration, 0, 4096)
		for pb.Next() {
			project := projects[int(picked.Add(1))%len(projects)]
			run := &domain.JobRun{
				ID: uuid.Must(uuid.NewV7()).String(), ProjectID: project.id, JobID: project.job.ID, Attempt: 1,
				Payload: json.RawMessage(`{"n":1}`),
			}
			start := time.Now()
			out, err := dispatcher.WorkerDispatch(ctx, run, project.job)
			if err != nil || TaskResultStatus(out) != "success" {
				b.Errorf("dispatch of %s: status %q, err %v", run.ID, TaskResultStatus(out), err)
				return
			}
			local = append(local, time.Since(start))
		}
		latencyMu.Lock()
		latencies = append(latencies, local...)
		latencyMu.Unlock()
	})
	b.StopTimer()
	stopDispatchProfile()

	dbTrips.Report(b, b.N)
	b.ReportMetric(float64(redisTrips.roundTrips.Load())/float64(b.N), "redis-rt/op")
	sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
	if len(latencies) > 0 {
		b.ReportMetric(float64(latencies[len(latencies)/2].Microseconds())/1000, "p50-ms")
		b.ReportMetric(float64(latencies[len(latencies)*99/100].Microseconds())/1000, "p99-ms")
	}
	b.ReportMetric(float64(heapAfter-heapBefore)/float64(streams), "heap-B/stream")
	b.ReportMetric(float64(goroutinesAfter-goroutinesBefore)/float64(streams), "goroutines/stream")
	b.ReportMetric(float64(connectTime.Microseconds())/float64(streams), "connect-us/stream")
	sort.Slice(connectLatencies, func(i, j int) bool { return connectLatencies[i] < connectLatencies[j] })
	if len(connectLatencies) > 0 {
		b.ReportMetric(float64(connectLatencies[len(connectLatencies)/2].Microseconds())/1000, "connect-p50-ms")
		b.ReportMetric(float64(connectLatencies[len(connectLatencies)*99/100].Microseconds())/1000, "connect-p99-ms")
	}
	b.ReportMetric(float64(streams)/connectTime.Seconds(), "connects/s")
}

// startPlaneWorker opens one worker stream, registers it, waits for the ack, and then answers
// every assignment with log lines and a result until ctx ends. A heartbeat goes out every
// planeHeartbeatEvery.
func startPlaneWorker(ctx context.Context, done *sync.WaitGroup, conn *grpc.ClientConn, project *planeProject, workerID string) error {
	streamCtx := metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+project.rawKey)
	stream, err := workerv1.NewWorkerServiceClient(conn).StreamTasks(streamCtx)
	if err != nil {
		return err
	}
	registration := &workerv1.WorkerRegistration{
		WorkerId: workerID, Name: workerID, Hostname: "bench", SdkVersion: "1.0.0", SdkLanguage: "go",
		Queues: []string{"default"}, SlotsTotal: 4, SlotsAvailable: 4,
	}
	if err := stream.Send(&workerv1.WorkerMessage{Payload: &workerv1.WorkerMessage_Registration{Registration: registration}}); err != nil {
		return err
	}
	if _, err := stream.Recv(); err != nil {
		return err
	}

	assignments := make(chan *workerv1.TaskAssignment, 8)
	done.Add(2)
	go func() {
		defer done.Done()
		defer close(assignments)
		for {
			msg, err := stream.Recv()
			if err != nil {
				return
			}
			if a := msg.GetTaskAssignment(); a != nil {
				assignments <- a
			}
		}
	}()
	go func() {
		defer done.Done()
		heartbeat := time.NewTicker(planeHeartbeatEvery)
		defer heartbeat.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-heartbeat.C:
				beat := &workerv1.Heartbeat{SlotsAvailable: 4, TimestampUnix: time.Now().Unix()}
				if stream.Send(&workerv1.WorkerMessage{Payload: &workerv1.WorkerMessage_Heartbeat{Heartbeat: beat}}) != nil {
					return
				}
			case a, ok := <-assignments:
				if !ok {
					return
				}
				for range planeLogLinesPerTask {
					line := &workerv1.LogLine{
						RunId: a.RunId, Level: "info", Message: "processed one record of the batch",
						TimestampUnixMs: time.Now().UnixMilli(),
					}
					if stream.Send(&workerv1.WorkerMessage{Payload: &workerv1.WorkerMessage_LogLine{LogLine: line}}) != nil {
						return
					}
				}
				result := &workerv1.TaskResult{
					RunId: a.RunId, Status: "success", OutputJson: []byte(`{"ok":true}`), DurationMs: 1,
					AssignmentId: a.AssignmentId, Attempt: a.Attempt,
				}
				if stream.Send(&workerv1.WorkerMessage{Payload: &workerv1.WorkerMessage_TaskResult{TaskResult: result}}) != nil {
					return
				}
			}
		}
	}()
	return nil
}
