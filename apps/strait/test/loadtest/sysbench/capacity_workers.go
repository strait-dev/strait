package main

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/leonardomso/tick"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"

	"strait/internal/domain"
	"strait/internal/workers/proto/workerv1"
	"strait/internal/workers/protocol"
)

const (
	// streamsPerKey is the most worker streams one API key may hold.
	streamsPerKey = 100
	// streamsPerProject is what a project may hold, with room below its cap.
	streamsPerProject = 500
	// streamsPerConn is how many streams share one client connection.
	streamsPerConn = 20
	// connectWorkers bounds how many streams connect at once.
	connectWorkers = 64
	workerQueue    = "cap"
)

// workerPool is the gRPC worker streams of a cell. Each stream answers every
// assignment with a success and records when the assignment arrived.
type workerPool struct {
	cancel  context.CancelFunc
	conns   []*grpc.ClientConn
	wg      sync.WaitGroup
	started sync.Map
	open    atomic.Int64
}

// waitStarted waits until every run has been assigned to a worker or the
// timeout passes.
func (w *workerPool) waitStarted(ctx context.Context, ids []string, timeout time.Duration) int {
	deadline := time.Now().Add(timeout)
	for {
		n := 0
		for _, id := range ids {
			if _, ok := w.started.Load(id); ok {
				n++
			}
		}
		if n >= len(ids) || time.Now().After(deadline) || ctx.Err() != nil {
			return n
		}
		time.Sleep(100 * time.Millisecond)
	}
}

func (w *workerPool) startOf(id string) (time.Time, bool) {
	v, ok := w.started.Load(id)
	if !ok {
		return time.Time{}, false
	}
	return v.(time.Time), true
}

// rawRunID is the UUID behind the prefixed run id of an assignment, which is the id the HTTP API
// returns. A server of an earlier version sends the UUID itself.
func rawRunID(sent string) string {
	id, err := domain.ParseID(domain.IDPrefixRun, sent)
	if err != nil {
		return sent
	}
	return id.String()
}

func (w *workerPool) close() {
	w.cancel()
	for _, c := range w.conns {
		_ = c.Close()
	}
	w.wg.Wait()
}

// startWorkers connects count streams spread over the keys, each key at most
// streamsPerKey streams, and returns when every stream is registered.
func startWorkers(ctx context.Context, addr string, keys []string, count int) (*workerPool, error) {
	wctx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	w := &workerPool{cancel: cancel}
	for range (count + streamsPerConn - 1) / streamsPerConn {
		conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			w.close()
			return nil, fmt.Errorf("dial %s: %w", addr, err)
		}
		w.conns = append(w.conns, conn)
	}
	err := tick.ForEachIndex(ctx, connectWorkers, "connect worker", count, func(ctx context.Context, i int) error {
		key := keys[(i/streamsPerKey)%len(keys)]
		if err := w.connect(ctx, wctx, w.conns[i/streamsPerConn], key, fmt.Sprintf("cap-worker-%05d", i)); err != nil {
			return fmt.Errorf("worker %d: %w", i, err)
		}
		return nil
	})
	if err != nil {
		w.close()
		return nil, err
	}
	return w, nil
}

// connect opens one stream, registers it, and serves it until wctx ends.
func (w *workerPool) connect(setup, wctx context.Context, conn *grpc.ClientConn, key, id string) error {
	sctx, cancel := context.WithCancel(wctx)
	stream, err := workerv1.NewWorkerServiceClient(conn).StreamTasks(metadata.AppendToOutgoingContext(sctx, "authorization", "Bearer "+key))
	if err != nil {
		cancel()
		return fmt.Errorf("open stream: %w", err)
	}
	const slots = 8
	reg := &workerv1.WorkerRegistration{
		WorkerId: id, Name: id, Hostname: "capacity", SdkVersion: "1.0.0", SdkLanguage: "go",
		Queues: []string{workerQueue}, SlotsTotal: slots, SlotsAvailable: slots,
		ProtocolVersion: protocol.Current().Protocol.Newest().String(),
	}
	if err := stream.Send(&workerv1.WorkerMessage{Payload: &workerv1.WorkerMessage_Registration{Registration: reg}}); err != nil {
		cancel()
		return fmt.Errorf("register: %w", err)
	}
	if _, err := stream.Recv(); err != nil {
		cancel()
		return fmt.Errorf("registration ack: %w", err)
	}
	if err := setup.Err(); err != nil {
		cancel()
		return fmt.Errorf("setup ended: %w", err)
	}
	w.open.Add(1)
	var sendMu sync.Mutex
	send := func(msg *workerv1.WorkerMessage) {
		sendMu.Lock()
		defer sendMu.Unlock()
		_ = stream.Send(msg)
	}
	var tokens protocol.TokenKeeper
	w.wg.Add(2)
	go func() {
		defer w.wg.Done()
		defer cancel()
		defer w.open.Add(-1)
		for {
			msg, err := stream.Recv()
			if err != nil {
				return
			}
			tokens.Receive(msg, time.Now())
			a := msg.GetTaskAssignment()
			if a == nil {
				continue
			}
			w.started.LoadOrStore(rawRunID(a.GetRunId()), time.Now())
			// An SDK acknowledges an assignment before it starts the handler, so a run costs that too.
			send(&workerv1.WorkerMessage{Payload: &workerv1.WorkerMessage_Ack{Ack: &workerv1.Acknowledged{
				Id: a.GetRunId(), AssignmentId: a.GetAssignmentId(),
			}}})
			send(&workerv1.WorkerMessage{Payload: &workerv1.WorkerMessage_TaskResult{TaskResult: &workerv1.TaskResult{
				RunId: a.GetRunId(), Status: "success", OutputJson: []byte(`{"ok":true}`), DurationMs: 1,
				AssignmentId: a.GetAssignmentId(), Attempt: a.GetAttempt(),
			}}})
		}
	}()
	go func() {
		defer w.wg.Done()
		beat := time.NewTicker(5 * time.Second)
		defer beat.Stop()
		for {
			select {
			case <-sctx.Done():
				return
			case <-beat.C:
				send(&workerv1.WorkerMessage{Payload: &workerv1.WorkerMessage_Heartbeat{
					Heartbeat: &workerv1.Heartbeat{SlotsAvailable: slots, TimestampUnix: time.Now().Unix()},
				}})
				if refresh := tokens.Refresh(time.Now()); refresh != nil {
					send(refresh)
				}
			}
		}
	}()
	return nil
}

// workerArea is area 2: worker-mode jobs served by count gRPC streams.
func workerArea(name, title string, count int) area {
	return area{
		Name: name, Title: title, Unit: "triggers/s", Kind: kindRate, Warmup: true,
		Steps: []float64{50, 100, 150, 200, 300, 400, 600, 800, 1200},
		Env:   map[string]string{"GRPC_ENABLED": "true", "GRPC_ALLOW_PLAINTEXT": "true", "GRPC_BIND_ADDR": serverMachine.Addr},
		Setup: func(ctx context.Context, c *cell) (stepFunc, error) {
			projects := (count + streamsPerProject - 1) / streamsPerProject
			targets := make([]target, 0, projects)
			var keys []string
			remaining := count
			for range projects {
				project, err := c.e.newProject(ctx)
				if err != nil {
					return nil, err
				}
				jobID, err := c.e.client.createJob(ctx, jobSpec{Project: project, Name: "cap-worker", ExecutionMode: "worker", Queue: workerQueue})
				if err != nil {
					return nil, err
				}
				targets = append(targets, target{Project: project, JobID: jobID})
				share := min(remaining, streamsPerProject)
				remaining -= share
				for k := range (share + streamsPerKey - 1) / streamsPerKey {
					key, err := c.e.client.createAPIKey(ctx, project, fmt.Sprintf("cap-worker-%d", k))
					if err != nil {
						return nil, err
					}
					keys = append(keys, key)
				}
			}
			began := time.Now()
			workers, err := startWorkers(ctx, c.e.server.grpcAddr(), keys, count)
			if err != nil {
				return nil, fmt.Errorf("connect %d streams: %w", count, err)
			}
			c.cleanup = append(c.cleanup, workers.close)
			c.values["connect_secs"] = time.Since(began).Seconds()
			c.values["streams"] = float64(workers.open.Load())
			c.e.client.spreadAddresses(false)
			return c.jobLoadSeen(targets, workers), nil
		},
	}
}
