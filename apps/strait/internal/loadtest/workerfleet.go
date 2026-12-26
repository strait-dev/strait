//go:build loadtest

package loadtest

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"time"

	"github.com/leonardomso/tick"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	workerv1 "strait/internal/workers/proto/workerv1"
	"strait/internal/workers/protocol"
)

const (
	// fleetConnectTimeout is how long one connect attempt may take, from opening the stream to
	// the gateway's connected message.
	fleetConnectTimeout = 30 * time.Second
	fleetMinBackoff     = 250 * time.Millisecond
	fleetMaxBackoff     = 30 * time.Second
	// fleetBufferBytes keeps ten thousand client connections small. The messages of the test are
	// far smaller.
	fleetBufferBytes = 4 << 10
)

// FleetConfig is what one client process of a worker fleet runs. Every process of a fleet gets the
// same config and its own Share.
type FleetConfig struct {
	// Addr is the gateway's gRPC address. The fleet speaks plaintext: it is for a test server.
	Addr string `json:"addr"`
	// APIKeys are used in turn, one for each worker.
	APIKeys []string `json:"api_keys"`
	Queue   string   `json:"queue"`
	// Workers is the size of the whole fleet. This process runs the workers whose index is Share
	// more than a multiple of Shares.
	Workers int `json:"workers"`
	Share   int `json:"share"`
	Shares  int `json:"shares"`
	// StreamsPerConn is how many workers share one TCP connection. Real workers share none.
	StreamsPerConn int           `json:"streams_per_conn"`
	Ramp           time.Duration `json:"ramp_ns"`
	Heartbeat      time.Duration `json:"heartbeat_ns"`
	Slots          int32         `json:"slots"`
	// Work is how long a worker takes to answer an assignment.
	Work time.Duration `json:"work_ns"`
	// ProbeEvery makes every nth worker report when it sends each heartbeat. Zero reports none.
	ProbeEvery int `json:"probe_every"`
}

// FleetWorkerID is the worker id of the index-th worker of a fleet.
func FleetWorkerID(index int) string { return fmt.Sprintf("fleet-%06d", index) }

// Probed says whether the index-th worker reports its heartbeats.
func (c FleetConfig) Probed(index int) bool { return c.ProbeEvery > 0 && index%c.ProbeEvery == 0 }

func (c FleetConfig) validate() error {
	switch {
	case c.Addr == "" || c.Queue == "":
		return errors.New("worker fleet: the address and the queue are required")
	case len(c.APIKeys) == 0:
		return errors.New("worker fleet: at least one API key is required")
	case c.Workers < 1 || c.Slots < 1:
		return fmt.Errorf("worker fleet: %d workers of %d slots, both must be positive", c.Workers, c.Slots)
	case c.Shares < 1 || c.Share < 0 || c.Share >= c.Shares:
		return fmt.Errorf("worker fleet: share %d of %d does not exist", c.Share, c.Shares)
	case c.StreamsPerConn < 1:
		return fmt.Errorf("worker fleet: %d streams per connection, must be positive", c.StreamsPerConn)
	case c.Heartbeat <= 0:
		return fmt.Errorf("worker fleet: a heartbeat interval of %s, must be positive", c.Heartbeat)
	}
	return nil
}

// Fleet is the workers of one client process.
type Fleet struct {
	cfg      FleetConfig
	recorder *fleetRecorder
	// stop is closed when the workers have to leave.
	stop     chan struct{}
	stopOnce sync.Once
}

// NewFleet returns the workers cfg describes. Run connects them.
func NewFleet(cfg FleetConfig) (*Fleet, error) {
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	return &Fleet{cfg: cfg, recorder: newFleetRecorder(), stop: make(chan struct{})}, nil
}

// Stop makes every worker close its side of the stream and end once the gateway has closed the
// other. Run then returns.
func (f *Fleet) Stop() { f.stopOnce.Do(func() { close(f.stop) }) }

// Report returns what happened since the call before.
func (f *Fleet) Report() FleetReport { return f.recorder.take() }

// Run connects the workers along the ramp and holds them until Stop or the end of ctx. A worker
// that loses its stream connects again, as an SDK does.
func (f *Fleet) Run(ctx context.Context) error {
	var conns []*grpc.ClientConn
	defer func() {
		for _, conn := range conns {
			_ = conn.Close()
		}
	}()
	return runLoad(ctx, func(ctx context.Context, workers *tick.Group) error {
		return f.ramp(ctx, workers, &conns)
	})
}

// ramp starts the workers of this process one after the other. They share conns, which Run
// closes after the last worker left.
func (f *Fleet) ramp(ctx context.Context, workers *tick.Group, shared *[]*grpc.ClientConn) error {
	ramp := ConnectRamp{Workers: f.cfg.Workers, Over: f.cfg.Ramp}
	began := time.Now()
	for position, index := 0, f.cfg.Share; index < f.cfg.Workers; position, index = position+1, index+f.cfg.Shares {
		if !f.sleep(ctx, time.Until(began.Add(ramp.At(index)))) {
			return nil
		}
		if position%f.cfg.StreamsPerConn == 0 {
			conn, err := f.dial()
			if err != nil {
				return err
			}
			*shared = append(*shared, conn)
		}
		w := &fleetWorker{
			fleet:  f,
			client: workerv1.NewWorkerServiceClient((*shared)[len(*shared)-1]),
			id:     FleetWorkerID(index),
			key:    f.cfg.APIKeys[index%len(f.cfg.APIKeys)],
			probed: f.cfg.Probed(index),
		}
		workers.Go("fleet worker", func(context.Context) (tick.None, error) { return tick.None{}, w.run(ctx) })
	}
	return nil
}

func (f *Fleet) dial() (*grpc.ClientConn, error) {
	conn, err := grpc.NewClient(f.cfg.Addr,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithReadBufferSize(fleetBufferBytes),
		grpc.WithWriteBufferSize(fleetBufferBytes),
	)
	if err != nil {
		return nil, fmt.Errorf("worker fleet: dial %s: %w", f.cfg.Addr, err)
	}
	return conn, nil
}

// sleep waits for d and says whether the fleet still runs.
func (f *Fleet) sleep(ctx context.Context, d time.Duration) bool {
	timer := time.NewTimer(max(d, 0))
	defer timer.Stop()
	select {
	case <-timer.C:
		return true
	case <-f.stop:
		return false
	case <-ctx.Done():
		return false
	}
}

// fleetWorker is one connected worker.
type fleetWorker struct {
	fleet  *Fleet
	client workerv1.WorkerServiceClient
	id     string
	key    string
	probed bool
	// held is how many assignments the worker holds and has not answered: its heartbeats report the
	// slots left, as a worker's do, and an assignment beyond its slots is counted.
	held atomic.Int32
}

// run keeps the worker connected until the fleet stops. It returns an error only for a
// goroutine that panicked; a lost stream is counted and connected again.
func (w *fleetWorker) run(ctx context.Context) error {
	backoff := fleetMinBackoff
	for {
		connected, err := w.session(ctx)
		if _, panicked := errors.AsType[*tick.PanicError](err); panicked {
			return err
		}
		select {
		case <-w.fleet.stop:
			return nil
		case <-ctx.Done():
			return nil
		default:
		}
		if connected {
			w.fleet.recorder.disconnected(fleetReason(err))
			backoff = fleetMinBackoff
		} else {
			w.fleet.recorder.refused(fleetReason(err))
		}
		// Half of the wait is random, so workers that lost their streams together do not all
		// come back at once.
		if !w.fleet.sleep(ctx, backoff/2+rand.N(backoff/2)) {
			return nil
		}
		backoff = min(backoff*2, fleetMaxBackoff)
	}
}

// session is one stream, from the registration to its end.
func (w *fleetWorker) session(ctx context.Context) (connected bool, err error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	began := time.Now()
	// The timer ends only an attempt that is not connected yet.
	late := time.AfterFunc(fleetConnectTimeout, cancel)
	defer late.Stop()

	raw, err := w.client.StreamTasks(metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+w.key))
	if err != nil {
		return false, fmt.Errorf("open the stream: %w", err)
	}
	stream := &fleetStream{stream: raw}
	if err := stream.send(w.registration()); err != nil {
		return false, stream.endReason(err)
	}
	var tokens protocol.TokenKeeper
	if err := awaitConnected(raw, &tokens); err != nil {
		return false, err
	}
	if !late.Stop() {
		return false, context.DeadlineExceeded
	}
	w.fleet.recorder.connected(time.Since(began))
	defer w.fleet.recorder.left()

	return true, runLoad(ctx, func(live context.Context, g *tick.Group) error {
		// A failure of the group ends the stream, which is what the read waits for.
		context.AfterFunc(live, cancel)
		g.Go("heartbeats", task(func() { w.beat(live, stream, &tokens) }))
		return w.receive(live, g, stream, &tokens)
	})
}

// receive answers the assignments of one stream until the stream ends, and returns why it did.
func (w *fleetWorker) receive(ctx context.Context, g *tick.Group, stream *fleetStream, tokens *protocol.TokenKeeper) error {
	for {
		msg, err := stream.stream.Recv()
		if err != nil {
			return err
		}
		received := time.Now()
		tokens.Receive(msg, received)
		assignment := msg.GetTaskAssignment()
		if assignment == nil {
			continue
		}
		w.fleet.recorder.assigned(assignment, received)
		w.fleet.recorder.holding(w.held.Add(1), w.fleet.cfg.Slots)
		if err := stream.send(fleetAck(assignment)); err != nil {
			return stream.endReason(err)
		}
		if w.fleet.cfg.Work <= 0 {
			w.answer(stream, assignment)
			continue
		}
		g.Go("assignment", task(func() {
			timer := time.NewTimer(w.fleet.cfg.Work)
			defer timer.Stop()
			select {
			case <-timer.C:
				w.answer(stream, assignment)
			case <-ctx.Done():
				w.held.Add(-1)
			}
		}))
	}
}

func awaitConnected(stream workerv1.WorkerService_StreamTasksClient, tokens *protocol.TokenKeeper) error {
	for {
		msg, err := stream.Recv()
		if err != nil {
			return fmt.Errorf("wait for the connected message: %w", err)
		}
		if msg.GetConnected() != nil {
			tokens.Receive(msg, time.Now())
			return nil
		}
	}
}

func (w *fleetWorker) registration() *workerv1.WorkerMessage {
	return &workerv1.WorkerMessage{Payload: &workerv1.WorkerMessage_Registration{Registration: &workerv1.WorkerRegistration{
		WorkerId: w.id, Name: w.id, Hostname: "worker-fleet", SdkVersion: "loadtest/1.0", SdkLanguage: "go",
		Queues: []string{w.fleet.cfg.Queue}, SlotsTotal: w.fleet.cfg.Slots, SlotsAvailable: w.fleet.cfg.Slots,
		ProtocolVersion: protocol.Current().Protocol.Newest().String(),
	}}}
}

// beat sends the heartbeats and the token refreshes of one stream, and closes the stream when the
// fleet stops. The first heartbeat comes after a random part of the interval, so the heartbeats of
// a fleet spread over it whatever the ramp was.
func (w *fleetWorker) beat(ctx context.Context, stream *fleetStream, tokens *protocol.TokenKeeper) {
	every := w.fleet.cfg.Heartbeat
	timer := time.NewTimer(rand.N(every))
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-w.fleet.stop:
			stream.closeSend()
			return
		case <-timer.C:
			timer.Reset(every)
			now := time.Now()
			if stream.send(w.heartbeat(now)) != nil {
				return
			}
			w.fleet.recorder.beat(w.id, now, w.probed)
			if refresh := tokens.Refresh(now); refresh != nil && stream.send(refresh) != nil {
				return
			}
		}
	}
}

func (w *fleetWorker) heartbeat(now time.Time) *workerv1.WorkerMessage {
	return &workerv1.WorkerMessage{Payload: &workerv1.WorkerMessage_Heartbeat{
		Heartbeat: &workerv1.Heartbeat{SlotsAvailable: max(w.fleet.cfg.Slots-w.held.Load(), 0), TimestampUnix: now.Unix()},
	}}
}

// fleetAck says that the worker took an assignment. An SDK sends it before it starts the handler, so the
// gateway pays for it on every run.
func fleetAck(a *workerv1.TaskAssignment) *workerv1.WorkerMessage {
	return &workerv1.WorkerMessage{Payload: &workerv1.WorkerMessage_Ack{
		Ack: &workerv1.Acknowledged{Id: a.GetRunId(), AssignmentId: a.GetAssignmentId()},
	}}
}

// answer sends the result of an assignment. The slot is free once the result is on its way, as a worker's
// is, so the next assignment may arrive before the send returns.
func (w *fleetWorker) answer(stream *fleetStream, a *workerv1.TaskAssignment) {
	w.held.Add(-1)
	err := stream.send(&workerv1.WorkerMessage{Payload: &workerv1.WorkerMessage_TaskResult{TaskResult: &workerv1.TaskResult{
		RunId: a.GetRunId(), AssignmentId: a.GetAssignmentId(), Attempt: a.GetAttempt(), ClaimGeneration: a.GetClaimGeneration(),
		Status: protocol.ResultSuccess, OutputJson: []byte(`{"ok":true}`), DurationMs: max(w.fleet.cfg.Work.Milliseconds(), 1),
	}}})
	if err == nil {
		w.fleet.recorder.answered()
	}
}

// fleetStream serializes the sends of one stream, which gRPC does not allow at the same time.
type fleetStream struct {
	mu     sync.Mutex
	stream workerv1.WorkerService_StreamTasksClient
	closed bool
}

func (s *fleetStream) send(msg *workerv1.WorkerMessage) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return io.ErrClosedPipe
	}
	return s.stream.Send(msg)
}

func (s *fleetStream) closeSend() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.closed = true
	_ = s.stream.CloseSend()
}

// endReason is why the gateway closed a stream a send failed on. The send itself says only EOF.
func (s *fleetStream) endReason(err error) error {
	if !errors.Is(err, io.EOF) {
		return err
	}
	if _, recvErr := s.stream.Recv(); recvErr != nil {
		return recvErr
	}
	return err
}

// fleetReason names the end of a stream for a count: the gateway's error code where it sent one,
// else the gRPC code. It holds no worker or project id, so the counts stay few.
func fleetReason(err error) string {
	if errors.Is(err, io.EOF) {
		return "closed by the gateway"
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return "connect timeout"
	}
	st, ok := status.FromError(err)
	if !ok {
		return "other"
	}
	for _, detail := range st.Details() {
		if refusal, ok := detail.(*workerv1.ErrorDetail); ok {
			return refusal.GetCode().String()
		}
	}
	return st.Code().String()
}
