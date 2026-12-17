//go:build crash

package crash

import (
	"context"
	"crypto/sha256"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"

	workerv1 "strait/internal/workers/proto/workerv1"
	"strait/internal/workers/protocol"
	"strait/internal/workflowclient"
)

// WorkflowWorkerConfig describes a fake customer worker that serves code-first workflows on the worker stream.
type WorkflowWorkerConfig struct {
	// Addrs are gateway gRPC addresses. The worker connects to the first and, each time its stream ends, to the
	// next one in turn.
	Addrs []string
	// APIKey needs WorkerScope and workflows:write, which registers the code version.
	APIKey      string
	WorkerID    string
	Queue       string
	CodeVersion string
	// Workflows are the functions the worker serves, by slug.
	Workflows map[string]workflowclient.Workflow
	// Slots is how many calls the worker runs at once. The default is 4.
	Slots int32
	// TimeoutMS bounds one call. The default is 20 s.
	TimeoutMS int64
	// DuplicateSaves sends every save twice, with the same save_id, and records both answers.
	DuplicateSaves bool
}

// WorkflowCallRecord is one call a WorkflowWorker received.
type WorkflowCallRecord struct {
	RunID   string
	Claim   int64
	Attempt int32
	Gateway string
	At      time.Time
	// Outcome is how the call ended on the worker; empty while it runs, or when the worker was stopped first.
	Outcome string
}

// SaveRecord is one step of a save a gateway answered.
type SaveRecord struct {
	RunID   string
	Step    string
	Claim   int64
	Gateway string
	// Fresh is true when the journal took the row from this save, false when it had the row already.
	Fresh bool
}

// streamSession is the stream a worker has open, once the gateway accepted its registration.
type streamSession struct {
	gateway string
	stream  workerv1.WorkerService_StreamTasksClient
	sendMu  sync.Mutex
	// done closes when the stream ends.
	done chan struct{}
}

func (s *streamSession) send(msg *workerv1.WorkerMessage) error {
	s.sendMu.Lock()
	defer s.sendMu.Unlock()
	select {
	case <-s.done:
		return context.Canceled
	default:
	}
	if err := s.stream.Send(msg); err != nil {
		return fmt.Errorf("send on the stream of %s: %w", s.gateway, err)
	}
	return nil
}

// WorkflowWorker is a fake customer worker that serves workflows over the gRPC worker plane, with the real
// client of the protocol (internal/workflowclient) behind a stream adapter. It keeps its calls going across
// streams: a save without an answer goes out again on the next stream, and the registration of the next stream
// names the calls it still runs, as an SDK does.
type WorkflowWorker struct {
	cfg WorkflowWorkerConfig
	// ctx is the lifetime of the worker, which every call of it ends with.
	ctx    context.Context //nolint:containedctx // see above
	cancel context.CancelFunc
	loop   goroutines
	calls  goroutines

	running atomic.Int32
	// abandon makes the next registration give up the calls that are open, as a worker that lost them does.
	abandon atomic.Bool

	mu      sync.Mutex
	cur     *streamSession
	changed signal
	streams []WorkerStream
	ids     map[string]string
	open    map[string]*streamCall
	records []WorkflowCallRecord
	saves   []SaveRecord
	// recordOf is the place of each call in records, by assignment id.
	recordOf map[string]int
	progress signal
}

// StartWorkflowWorker connects the worker and keeps it connected until Stop.
func StartWorkflowWorker(ctx context.Context, cfg WorkflowWorkerConfig) *WorkflowWorker {
	if cfg.Slots <= 0 {
		cfg.Slots = 4
	}
	if cfg.TimeoutMS == 0 {
		cfg.TimeoutMS = 20_000
	}
	ctx, cancel := context.WithCancel(ctx)
	w := &WorkflowWorker{
		cfg: cfg, ctx: ctx, cancel: cancel, ids: map[string]string{}, open: map[string]*streamCall{}, recordOf: map[string]int{},
	}
	w.loop.Go("workflow worker "+cfg.WorkerID, func() { w.run(ctx) })
	return w
}

// AbandonOnReconnect sets whether a later stream's registration reports the open calls as abandoned, and stops
// them, instead of reporting that they still run. An SDK that lost the work of a call does the first.
func (w *WorkflowWorker) AbandonOnReconnect(on bool) { w.abandon.Store(on) }

// Stop ends the worker as the kill of its process does: its calls get no answer.
func (w *WorkflowWorker) Stop() {
	w.cancel()
	w.loop.Wait()
	w.calls.Wait()
}

// WorkflowID is the id the gateway gave the workflow of slug when the worker registered it.
func (w *WorkflowWorker) WorkflowID(slug string) string {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.ids[slug]
}

// WaitRegistered waits until the gateway has registered the workflow of slug, and returns its id.
func (w *WorkflowWorker) WaitRegistered(ctx context.Context, slug string) (string, error) {
	err := pollFor(ctx, appPollEvery, func() bool { return w.WorkflowID(slug) != "" })
	if err != nil {
		return "", fmt.Errorf("worker %s: waiting for the registration of %s: %w", w.cfg.WorkerID, slug, err)
	}
	return w.WorkflowID(slug), nil
}

// Gateway is the address of the current or last stream.
func (w *WorkflowWorker) Gateway() string {
	w.mu.Lock()
	defer w.mu.Unlock()
	if len(w.streams) == 0 {
		return ""
	}
	return w.streams[len(w.streams)-1].Gateway
}

// Streams is how many streams the gateways accepted.
func (w *WorkflowWorker) Streams() int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return len(w.streams)
}

// Calls is every call received, in arrival order.
func (w *WorkflowWorker) Calls() []WorkflowCallRecord {
	w.mu.Lock()
	defer w.mu.Unlock()
	return slices.Clone(w.records)
}

// CallsOf is the calls of one run, by its row id.
func (w *WorkflowWorker) CallsOf(runID string) []WorkflowCallRecord {
	var out []WorkflowCallRecord
	for _, c := range w.Calls() {
		if rawRunID(c.RunID) == runID {
			out = append(out, c)
		}
	}
	return out
}

// SavesOf is the saves the gateways answered for one run, by its row id.
func (w *WorkflowWorker) SavesOf(runID string) []SaveRecord {
	w.mu.Lock()
	defer w.mu.Unlock()
	var out []SaveRecord
	for _, s := range w.saves {
		if rawRunID(s.RunID) == runID {
			out = append(out, s)
		}
	}
	return out
}

func (w *WorkflowWorker) run(ctx context.Context) {
	for i := 0; ctx.Err() == nil; i++ {
		w.session(ctx, w.cfg.Addrs[i%len(w.cfg.Addrs)])
		_ = sleepCtx(ctx, reconnectPause)
	}
}

// waitSession returns the stream that is open, waiting for one if there is none.
func (w *WorkflowWorker) waitSession(ctx context.Context) (*streamSession, error) {
	for {
		w.mu.Lock()
		cur, changed := w.cur, w.changed.wait()
		w.mu.Unlock()
		if cur != nil {
			select {
			case <-cur.done:
			default:
				return cur, nil
			}
		}
		select {
		case <-ctx.Done():
			return nil, fmt.Errorf("worker %s: no stream: %w", w.cfg.WorkerID, ctx.Err())
		case <-changed:
		case <-time.After(appPollEvery):
		}
	}
}

func (w *WorkflowWorker) registration() *workerv1.WorkerMessage {
	defs := make([]*workerv1.WorkflowDefinition, 0, len(w.cfg.Workflows))
	for slug := range w.cfg.Workflows {
		defs = append(defs, &workerv1.WorkflowDefinition{
			Slug: slug, TimeoutMs: w.cfg.TimeoutMS, RetryJson: []byte(`{"max_attempts":50,"max_delay_secs":2}`),
		})
	}
	slices.SortFunc(defs, func(a, b *workerv1.WorkflowDefinition) int { return compareStrings(a.GetSlug(), b.GetSlug()) })

	w.mu.Lock()
	var inFlight []*workerv1.InFlightTask
	var stop []func()
	for _, c := range w.open {
		switch {
		case c.gone:
		case !c.done && w.abandon.Load():
			t := inFlightOf(c, false, nil)
			t.Status, t.ErrorMessage = "abandoned", "stream lost"
			inFlight = append(inFlight, t)
			c.gone = true
			stop = append(stop, c.cancel)
		case !c.done:
			inFlight = append(inFlight, inFlightOf(c, false, nil))
		case c.sentOn != nil && !c.reported:
			// Its answer went out on a stream that has ended, and the gateway may not have taken it.
			c.reported = true
			inFlight = append(inFlight, inFlightOf(c, true, c.result))
		}
	}
	w.mu.Unlock()
	for _, cancel := range stop {
		cancel()
	}
	slices.SortFunc(inFlight, func(a, b *workerv1.InFlightTask) int { return compareStrings(a.GetAssignmentId(), b.GetAssignmentId()) })

	return &workerv1.WorkerMessage{Payload: &workerv1.WorkerMessage_Registration{Registration: &workerv1.WorkerRegistration{
		ProtocolVersion: protocol.Current().Protocol.Newest().String(),
		WorkerId:        w.cfg.WorkerID,
		Name:            "crash-workflow-worker",
		Queues:          []string{w.cfg.Queue},
		SdkVersion:      "crash/1.0",
		SdkLanguage:     "go",
		Hostname:        "crash-harness",
		SlotsTotal:      w.cfg.Slots,
		SlotsAvailable:  w.cfg.Slots - w.running.Load(),
		InFlightTasks:   inFlight,
		Workflows:       defs,
		CodeVersion:     w.cfg.CodeVersion,
	}}}
}

func compareStrings(a, b string) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	}
	return 0
}

// session runs one stream until it ends or the worker stops.
func (w *WorkflowWorker) session(ctx context.Context, addr string) {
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
	sess := &streamSession{gateway: addr, stream: stream, done: make(chan struct{})}
	var tasks goroutines
	defer func() {
		close(sess.done)
		drop()
		tasks.Wait()
		w.mu.Lock()
		if w.cur == sess {
			w.cur = nil
		}
		w.changed.broadcast()
		w.mu.Unlock()
	}()
	if err := stream.Send(w.registration()); err != nil {
		return
	}

	var tokens protocol.TokenKeeper
	tasks.Go("heartbeat", func() { w.heartbeats(sctx, sess, &tokens) })
	for {
		msg, err := stream.Recv()
		if err != nil {
			return
		}
		tokens.Receive(msg, time.Now())
		w.onMessage(sess, msg) //nolint:contextcheck // a call ends with the worker, not with the stream it arrived on
	}
}

// heartbeats sends the heartbeat of the worker once a second, and the request for a new connection token when it
// is due, until the stream ends.
func (w *WorkflowWorker) heartbeats(ctx context.Context, sess *streamSession, tokens *protocol.TokenKeeper) {
	beat := time.NewTicker(time.Second)
	defer beat.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-beat.C:
		}
		msgs := []*workerv1.WorkerMessage{{Payload: &workerv1.WorkerMessage_Heartbeat{Heartbeat: &workerv1.Heartbeat{
			SlotsAvailable: w.cfg.Slots - w.running.Load(), TimestampUnix: time.Now().Unix(),
		}}}}
		if refresh := tokens.Refresh(time.Now()); refresh != nil {
			msgs = append(msgs, refresh)
		}
		for _, m := range msgs {
			if sess.send(m) != nil {
				return
			}
		}
	}
}

func (w *WorkflowWorker) onMessage(sess *streamSession, msg *workerv1.ServerMessage) {
	if c := msg.GetConnected(); c != nil {
		w.mu.Lock()
		for _, r := range c.GetWorkflows() {
			if r.GetError() == nil && r.GetWorkflowId() != "" {
				w.ids[r.GetSlug()] = r.GetWorkflowId()
			}
		}
		w.streams = append(w.streams, WorkerStream{Gateway: sess.gateway, Connected: time.Now()})
		w.cur = sess
		w.changed.broadcast()
		w.progress.broadcast()
		w.mu.Unlock()
	}
	if reply := msg.GetStepSaveReply(); reply != nil {
		w.mu.Lock()
		call := w.open[reply.GetAssignmentId()]
		w.mu.Unlock()
		if call != nil {
			call.deliver(reply)
		}
	}
	if cancel := msg.GetCancelTask(); cancel != nil {
		w.mu.Lock()
		call := w.open[cancel.GetAssignmentId()]
		w.mu.Unlock()
		if call != nil {
			call.cancel()
		}
	}
	if a := msg.GetTaskAssignment(); a != nil {
		w.take(sess, a)
	}
}

// take starts the call of one assignment. A call that came again on a later stream, because the engine sent it
// again, is run again: it is a new claim or the same one, and the gateway fences what it saves.
func (w *WorkflowWorker) take(sess *streamSession, a *workerv1.TaskAssignment) {
	call, err := callOf(a)
	if err != nil {
		return
	}
	code := w.cfg.Workflows[call.Workflow]
	if code == nil {
		return
	}
	cctx, cancel := context.WithCancel(w.ctx)
	sc := &streamCall{
		w: w, runID: a.GetRunId(), assignmentID: a.GetAssignmentId(), claim: a.GetClaimGeneration(), attempt: a.GetAttempt(),
		ids: map[[sha256.Size]byte]int64{}, waiting: map[int64]chan *workerv1.StepSaveReply{}, cancel: cancel,
	}
	w.mu.Lock()
	w.open[sc.assignmentID] = sc
	w.recordOf[sc.assignmentID] = len(w.records)
	w.records = append(w.records, WorkflowCallRecord{
		RunID: sc.runID, Claim: sc.claim, Attempt: sc.attempt, Gateway: sess.gateway, At: time.Now(),
	})
	w.progress.broadcast()
	w.mu.Unlock()
	w.running.Add(1)
	w.calls.Go("workflow call", func() {
		defer w.running.Add(-1)
		defer cancel()
		started := time.Now()
		out := workflowclient.Execute(cctx, &call, code, workflowclient.Env{Transport: sc, Now: time.Now}, started)
		if cctx.Err() != nil {
			return
		}
		w.answer(cctx, sc, out, time.Since(started))
	})
}

// answer sends the result of a call, on the stream that is open, and on the next one if that ends first.
func (w *WorkflowWorker) answer(ctx context.Context, c *streamCall, out *workflowclient.Outcome, took time.Duration) {
	tr := resultOf(c, out, took)
	w.mu.Lock()
	c.done, c.result = true, tr
	w.records[w.recordOf[c.assignmentID]].Outcome = out.Outcome
	w.progress.broadcast()
	w.mu.Unlock()
	for {
		sess, err := w.waitSession(ctx)
		if err != nil {
			return
		}
		if err := sess.send(&workerv1.WorkerMessage{Payload: &workerv1.WorkerMessage_TaskResult{TaskResult: tr}}); err != nil {
			continue
		}
		w.mu.Lock()
		c.sentOn = sess
		w.mu.Unlock()
		return
	}
}

// noteSaves records what a gateway answered to a save.
func (w *WorkflowWorker) noteSaves(c *streamCall, request *workflowclient.SaveRequest, r *workerv1.StepSaveReply, gateway string) {
	if r.GetError() != nil {
		return
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	for i, saved := range r.GetSaved() {
		if i >= len(request.Steps) {
			break
		}
		w.saves = append(w.saves, SaveRecord{
			RunID: c.runID, Step: request.Steps[i].Name, Claim: c.claim, Gateway: gateway, Fresh: saved.GetFresh(),
		})
	}
}
