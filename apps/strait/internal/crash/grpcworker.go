//go:build crash

package crash

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strconv"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	grpcstatus "google.golang.org/grpc/status"

	"strait/internal/domain"
	workerv1 "strait/internal/workers/proto/workerv1"
	"strait/internal/workers/protocol"
)

// WorkerScope is the API key scope a connected worker needs.
const WorkerScope = "workers:connect"

// GatewayProcesses returns a split deployment with n gateways: an api process,
// an engine, and gateway-1 to gateway-n, with the gRPC address of each gateway. The
// engine owns every worker-mode run, and the gateway that holds the worker's stream
// delivers it.
func GatewayProcesses(n int) (planes []ProcessSpec, grpcAddrs []string, err error) {
	gateways, addrs, err := workerPlanes(ModeGateway, n)
	if err != nil {
		return nil, nil, err
	}
	return append([]ProcessSpec{{Name: apiName, Mode: ModeAPI}, {Name: "engine", Mode: ModeEngine}}, gateways...), addrs, nil
}

// InProcessGateways returns n all processes, named gateway-1 to gateway-n, that
// each dispatch to the workers connected to them, and the gRPC address of each.
func InProcessGateways(n int) (planes []ProcessSpec, grpcAddrs []string, err error) {
	return workerPlanes(ModeAll, n)
}

func workerPlanes(mode Mode, n int) (planes []ProcessSpec, grpcAddrs []string, err error) {
	specs := make([]ProcessSpec, 0, n)
	addrs := make([]string, 0, n)
	for i := range n {
		port, err := freePort()
		if err != nil {
			return nil, nil, err
		}
		specs = append(specs, ProcessSpec{
			Name: fmt.Sprintf("gateway-%d", i+1),
			Mode: mode,
			Env: map[string]string{
				"GRPC_ENABLED":         trueValue,
				"GRPC_BIND_ADDR":       "127.0.0.1",
				"GRPC_PORT":            strconv.Itoa(port),
				"GRPC_ALLOW_PLAINTEXT": trueValue,
			},
		})
		addrs = append(addrs, fmt.Sprintf("127.0.0.1:%d", port))
	}
	return specs, addrs, nil
}

// CreateAPIKey creates an API key in the stack's project and returns the raw
// key. A stack that just started can answer 429 while the API's database
// admission control warms up, so it retries a throttled or unreachable
// request for up to a minute; any other answer ends it.
func (s *Stack) CreateAPIKey(ctx context.Context, name string, scopes []string) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	body := map[string]any{
		bodyProjectID: s.ProjectID(),
		bodyName:      name,
		"scopes":      scopes,
		// A key needs a lifetime unless the project sets a maximum.
		"expires_in_days": 1,
	}
	backoff := 100 * time.Millisecond
	for {
		var out struct {
			Key string `json:"key"`
		}
		status, err := s.post(ctx, "/v2/api-keys", "", body, &out)
		if err == nil && (status == http.StatusCreated || status == http.StatusOK) && out.Key != "" {
			return out.Key, nil
		}
		if status != 0 && status != http.StatusTooManyRequests && status != http.StatusServiceUnavailable {
			if err == nil {
				err = errors.New("the response has no key")
			}
			return "", fmt.Errorf("create api key %s: status %d: %w", name, status, err)
		}
		if serr := sleepCtx(ctx, backoff); serr != nil {
			return "", fmt.Errorf("create api key %s: %w (last status %d, last error: %w)", name, serr, status, errors.Join(err))
		}
		backoff = min(backoff*2, time.Second)
	}
}

// WorkerClientConfig describes a fake connected worker.
type WorkerClientConfig struct {
	// Addrs are gateway gRPC addresses. The client connects to the first and,
	// each time its stream drops, reconnects to the next one in turn.
	Addrs []string
	// APIKey needs WorkerScope.
	APIKey   string
	WorkerID string
	Queue    string
	// Slots is how many tasks the worker runs at once. The default is 1.
	Slots int32
	// Work is how long the worker takes for a task. The default is no time.
	Work time.Duration
	// NoReconnect makes the client stop after its first stream ends.
	NoReconnect bool
}

// Task is one assignment a fake worker received.
type Task struct {
	// RunID is the id the HTTP API uses, and sentRunID the prefixed form of it that the
	// assignment carried.
	RunID        string
	sentRunID    string
	AssignmentID string
	// IdempotencyKey is the dedupe key the assignment carried.
	IdempotencyKey string
	Attempt        int32
	// Gateway is the address of the stream the task arrived on.
	Gateway string
	At      time.Time
	// Answered is true when the worker sent a success result for the task;
	// a task lost to a dropped stream or a kill is never answered.
	Answered bool
	// Abandoned is true when the worker reported the task as abandoned in
	// the registration of a later stream, as an SDK does for work it lost.
	Abandoned bool
}

// WorkerStream is one stream of a fake worker, from the server's acknowledgment to its end.
type WorkerStream struct {
	// Gateway is the address the stream was opened to.
	Gateway          string
	Connected, Ended time.Time
	// Code is why the server ended the stream. It is unspecified while the stream is open, and when
	// the worker or the network ended it.
	Code workerv1.ErrorCode
}

// WorkerNotice is a server's message that it shuts down.
type WorkerNotice struct {
	Gateway, Reason string
	// Grace is how long the server said it goes on.
	Grace time.Duration
	At    time.Time
}

// rawRunID is the UUID behind a prefixed run id, or the text itself when it is none.
func rawRunID(public string) string {
	id, err := domain.ParseID(domain.IDPrefixRun, public)
	if err != nil {
		return public
	}
	return id.String()
}

// WorkerClient is a fake customer worker on the gRPC worker plane, running in
// the test process. Its ledger records every assignment and every result, so a
// test can count lost attempts and effects of worker-mode runs; a success
// result is the effect.
type WorkerClient struct {
	cfg    WorkerClientConfig
	cancel context.CancelFunc
	loop   goroutines

	// gate holds the tasks the worker receives; the call recorders hold calls
	// the same way.
	gate hold

	// leaving hands a Drain to the stream that is open, which answers with its index in streams.
	leaving chan chan int

	mu       sync.Mutex
	tasks    []Task
	streams  []WorkerStream
	notices  []WorkerNotice
	dropNext bool
	drop     context.CancelFunc
	// progress wakes the waiters on every change to tasks or streams.
	progress signal
}

// StartWorkerClient connects a fake worker and keeps it connected until Kill
// or Stop.
func StartWorkerClient(ctx context.Context, cfg WorkerClientConfig) *WorkerClient {
	if cfg.Slots <= 0 {
		cfg.Slots = 1
	}
	ctx, cancel := context.WithCancel(ctx)
	w := &WorkerClient{cfg: cfg, cancel: cancel, leaving: make(chan chan int)}
	w.loop.Go("worker "+cfg.WorkerID, func() { w.run(ctx) })
	return w
}

// Hold makes the worker keep every task it receives from now on open,
// without a result, until Release.
func (w *WorkerClient) Hold() { w.gate.Hold() }

// Release answers every held task on the stream it arrived on, if that
// stream is still open, and stops holding new ones.
func (w *WorkerClient) Release() { w.gate.Release() }

// DropAfterNextResult makes the worker close its connection right after it
// sends its next result, before the server can acknowledge it.
func (w *WorkerClient) DropAfterNextResult() {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.dropNext = true
}

// DropConnection closes the current connection at once, as a network cut
// does; the worker then reconnects unless NoReconnect is set.
func (w *WorkerClient) DropConnection() {
	w.mu.Lock()
	drop := w.drop
	w.mu.Unlock()
	if drop != nil {
		drop()
	}
}

// Drain shuts the worker down as an SDK does when its process is told to stop: it says so, waits for
// the confirmation that no task follows, finishes the tasks it has, ends its side of the stream and
// waits until the server ends the other one. The worker then connects again, as a new process does,
// unless NoReconnect is set.
func (w *WorkerClient) Drain(ctx context.Context) error {
	taken := make(chan int, 1)
	select {
	case w.leaving <- taken:
	case <-ctx.Done():
		return fmt.Errorf("worker %s: no open stream to drain: %w", w.cfg.WorkerID, ctx.Err())
	}
	mine := <-taken
	_, err := w.waitFor(ctx, "the end of its drained stream", func() bool {
		return !w.streams[mine].Ended.IsZero()
	})
	return err
}

// Kill closes the connection at once and never reconnects, as a SIGKILL of
// the customer's worker process does: open tasks get no result.
func (w *WorkerClient) Kill() {
	w.cancel()
	w.loop.Wait()
}

// Stop is Kill for cleanup.
func (w *WorkerClient) Stop() { w.Kill() }

// Tasks returns a copy of every assignment received, in arrival order.
func (w *WorkerClient) Tasks() []Task {
	w.mu.Lock()
	defer w.mu.Unlock()
	out := make([]Task, len(w.tasks))
	copy(out, w.tasks)
	return out
}

// Streams counts the streams the server acknowledged, reconnects included.
func (w *WorkerClient) Streams() int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return len(w.streams)
}

// StreamLog returns a copy of every stream the server acknowledged, in order.
func (w *WorkerClient) StreamLog() []WorkerStream {
	w.mu.Lock()
	defer w.mu.Unlock()
	return slices.Clone(w.streams)
}

// Notices returns a copy of every message of a server that it shuts down, in arrival order.
func (w *WorkerClient) Notices() []WorkerNotice {
	w.mu.Lock()
	defer w.mu.Unlock()
	return slices.Clone(w.notices)
}

// Gateway is the address of the current or last stream.
func (w *WorkerClient) Gateway() string {
	w.mu.Lock()
	defer w.mu.Unlock()
	if len(w.streams) == 0 {
		return ""
	}
	return w.streams[len(w.streams)-1].Gateway
}

// WaitTasks waits until at least n assignments arrived and returns them.
func (w *WorkerClient) WaitTasks(ctx context.Context, n int) ([]Task, error) {
	return w.waitFor(ctx, fmt.Sprintf("%d tasks", n), func() bool { return len(w.tasks) >= n })
}

// WaitStreams waits until the server acknowledged at least n streams.
func (w *WorkerClient) WaitStreams(ctx context.Context, n int) error {
	_, err := w.waitFor(ctx, fmt.Sprintf("%d streams", n), func() bool { return len(w.streams) >= n })
	return err
}

func (w *WorkerClient) waitFor(ctx context.Context, what string, done func() bool) ([]Task, error) {
	for {
		w.mu.Lock()
		ok := done()
		progress := w.progress.wait()
		w.mu.Unlock()
		if ok {
			return w.Tasks(), nil
		}
		select {
		case <-ctx.Done():
			return w.Tasks(), fmt.Errorf("worker %s: waiting for %s: %w", w.cfg.WorkerID, what, ctx.Err())
		case <-progress:
		}
	}
}

func (w *WorkerClient) run(ctx context.Context) {
	for i := 0; ctx.Err() == nil; i++ {
		addr := w.cfg.Addrs[i%len(w.cfg.Addrs)]
		w.session(ctx, addr)
		if w.cfg.NoReconnect {
			return
		}
		_ = sleepCtx(ctx, reconnectPause)
	}
}

// session runs one stream until it fails or the worker is killed. Stream
// sends happen only in this goroutine; task goroutines hand results back
// through results.
//
//nolint:cyclop,gocognit,gocyclo,maintidx // crash harness: one scenario read top to bottom, proved only by the kill suite
func (w *WorkerClient) session(ctx context.Context, addr string) {
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return
	}
	defer conn.Close()
	sctx, drop := context.WithCancel(ctx)
	defer drop()
	stream, err := workerv1.NewWorkerServiceClient(conn).StreamTasks(
		metadata.NewOutgoingContext(sctx, metadata.Pairs("authorization", "Bearer "+w.cfg.APIKey)))
	if err != nil {
		return
	}
	// Every task an earlier stream dropped without a result is reported as
	// abandoned, so the server can retry it.
	w.mu.Lock()
	var inFlight []*workerv1.InFlightTask
	var reported []int
	for i, t := range w.tasks {
		if !t.Answered && !t.Abandoned {
			inFlight = append(inFlight, &workerv1.InFlightTask{
				RunId: t.sentRunID, Status: "abandoned", ErrorMessage: "stream lost", AssignmentId: t.AssignmentID, Attempt: t.Attempt,
			})
			reported = append(reported, i)
		}
	}
	w.mu.Unlock()
	if err := stream.Send(&workerv1.WorkerMessage{Payload: &workerv1.WorkerMessage_Registration{Registration: &workerv1.WorkerRegistration{
		ProtocolVersion: protocol.Current().Protocol.Newest().String(),
		WorkerId:        w.cfg.WorkerID,
		Name:            "crash-worker",
		Queues:          []string{w.cfg.Queue},
		SdkVersion:      "crash/1.0",
		SdkLanguage:     "go",
		Hostname:        "crash-harness",
		SlotsTotal:      w.cfg.Slots,
		SlotsAvailable:  w.cfg.Slots,
		InFlightTasks:   inFlight,
	}}}); err != nil {
		return
	}
	w.mu.Lock()
	for _, i := range reported {
		w.tasks[i].Abandoned = true
	}
	w.drop = drop
	w.mu.Unlock()

	var tokens protocol.TokenKeeper
	var tasks goroutines
	// acked is set by the receiving goroutine, which has ended by the time it is read.
	acked, code := false, workerv1.ErrorCode_ERROR_CODE_UNSPECIFIED
	defer func() {
		drop()
		tasks.Wait()
		if !acked {
			return
		}
		w.mu.Lock()
		defer w.mu.Unlock()
		last := &w.streams[len(w.streams)-1]
		last.Ended, last.Code = time.Now(), code
		w.progress.broadcast()
	}()
	inbound := make(chan *workerv1.TaskAssignment)
	// connected has the index of the stream once the server takes a drain on it. confirmed has a value once
	// every task that comes on the stream has gone through inbound.
	connected, confirmed := make(chan int, 1), make(chan struct{}, 1)
	results := make(chan int, 64)
	tasks.Go("receive", func() {
		mine := 0
		for {
			msg, err := stream.Recv()
			if err != nil {
				code = closeCode(err)
				drop()
				return
			}
			tokens.Receive(msg, time.Now())
			// The server acknowledges after the stream replaced any older one,
			// so only then is the stream open for the tests that order two.
			if msg.GetAck() != nil {
				acked = true
				w.mu.Lock()
				mine = len(w.streams)
				w.streams = append(w.streams, WorkerStream{Gateway: addr, Connected: time.Now()})
				w.progress.broadcast()
				w.mu.Unlock()
			}
			if msg.GetConnected() != nil {
				connected <- mine
			}
			if msg.GetDrainConfirmed() != nil {
				confirmed <- struct{}{}
			}
			if n := msg.GetDrain(); n != nil {
				w.mu.Lock()
				w.notices = append(w.notices, WorkerNotice{
					Gateway: addr, Reason: n.GetReason(), Grace: time.Duration(n.GetGraceMs()) * time.Millisecond, At: time.Now(),
				})
				w.progress.broadcast()
				w.mu.Unlock()
			}
			if a := msg.GetTaskAssignment(); a != nil {
				select {
				case inbound <- a:
				case <-sctx.Done():
					return
				}
			}
		}
	})

	running := int32(0)
	beat := time.NewTicker(time.Second)
	defer beat.Stop()
	var leaving <-chan chan int
	mine, last := 0, false
	for {
		if last && running == 0 {
			// Closing the connection instead could lose an answer the server has not read.
			if err := stream.CloseSend(); err == nil {
				<-sctx.Done()
			}
			return
		}
		select {
		case <-sctx.Done():
			return
		case mine = <-connected:
			leaving = w.leaving
		case taken := <-leaving:
			// Asked once, so confirmed has room for the answer.
			leaving = nil
			taken <- mine
			if err := stream.Send(&workerv1.WorkerMessage{Payload: &workerv1.WorkerMessage_Drain{
				Drain: &workerv1.DrainRequest{Reason: "deploy of the worker"},
			}}); err != nil {
				return
			}
		case <-confirmed:
			last = true
		case <-beat.C:
			if err := stream.Send(&workerv1.WorkerMessage{Payload: &workerv1.WorkerMessage_Heartbeat{Heartbeat: &workerv1.Heartbeat{
				SlotsAvailable: w.cfg.Slots - running, TimestampUnix: time.Now().Unix(),
			}}}); err != nil {
				return
			}
			if refresh := tokens.Refresh(time.Now()); refresh != nil {
				if err := stream.Send(refresh); err != nil {
					return
				}
			}
		case a := <-inbound:
			running++
			w.mu.Lock()
			idx := len(w.tasks)
			w.tasks = append(w.tasks, Task{
				RunID: rawRunID(a.GetRunId()), sentRunID: a.GetRunId(), AssignmentID: a.GetAssignmentId(), IdempotencyKey: a.GetIdempotencyKey(),
				Attempt: a.GetAttempt(), Gateway: addr, At: time.Now(),
			})
			w.progress.broadcast()
			w.mu.Unlock()
			attempt := int(a.GetAttempt())
			tasks.Go("task", func() {
				if sleepCtx(sctx, w.cfg.Work) != nil || !w.gate.Await(sctx, attempt) {
					return
				}
				select {
				case results <- idx:
				case <-sctx.Done():
				}
			})
		case idx := <-results:
			running--
			w.mu.Lock()
			t := w.tasks[idx]
			w.mu.Unlock()
			err := stream.Send(&workerv1.WorkerMessage{Payload: &workerv1.WorkerMessage_TaskResult{TaskResult: &workerv1.TaskResult{
				RunId: t.sentRunID, Status: "success", OutputJson: []byte(`{"ok":true}`), AssignmentId: t.AssignmentID, Attempt: t.Attempt,
			}}})
			if err != nil {
				return
			}
			w.mu.Lock()
			w.tasks[idx].Answered = true
			dropNow := w.dropNext
			w.dropNext = false
			w.progress.broadcast()
			w.mu.Unlock()
			if dropNow {
				// Close the connection without waiting for anything the
				// server sends back.
				_ = conn.Close()
				return
			}
		}
	}
}

// closeCode is the code a server ended a stream with, or unspecified when it gave none.
func closeCode(err error) workerv1.ErrorCode {
	for _, detail := range grpcstatus.Convert(err).Details() {
		if d, ok := detail.(*workerv1.ErrorDetail); ok {
			return d.GetCode()
		}
	}
	return workerv1.ErrorCode_ERROR_CODE_UNSPECIFIED
}
