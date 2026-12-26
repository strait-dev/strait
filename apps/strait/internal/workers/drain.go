package workers

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"strait/internal/domain"
	"strait/internal/store"
	workerv1 "strait/internal/workers/proto/workerv1"
)

// How a process that holds worker streams shuts down. The order of the steps is the contract of
// specs/gatewaydrain, and each step there names what goes wrong without it.

const (
	// defaultDrainTimeout is how long calls get to finish with no WORKER_DRAIN_TIMEOUT set.
	defaultDrainTimeout = 30 * time.Second
	// drainLook is how often a drain looks for streams with nothing left to do.
	drainLook = 50 * time.Millisecond
	// markRetryWait is the wait between two tries to take the workers out of service.
	markRetryWait = 250 * time.Millisecond
	// streamFlushTimeout is how long a worker that does not read gets for what its stream still has
	// to send when the server ends it.
	streamFlushTimeout = 2 * time.Second
	// recvQuiet and recvQuietLimit bound the wait for the answers the transport holds when the server
	// ends a stream.
	recvQuiet      = 100 * time.Millisecond
	recvQuietLimit = 5 * time.Second
	// handlersEndTimeout is how long the handlers get once their streams are over: one that stores an
	// answer tries for defaultResultRetryWindow and one last taskResultWriteTimeout, then writes what
	// the end of the stream means. Only a defect takes longer.
	handlersEndTimeout = time.Minute
	// connectionsEndTimeout is how long connections get to close once no handler is left. Those of
	// peers that are gone do not close by themselves.
	connectionsEndTimeout = 2 * time.Second

	drainNoticeReason = "the server is shutting down"
)

// streamCount counts the handlers of worker streams, and lets none start once it is closed. The
// gRPC server counts them too, but stopping it by force closes their connections first.
type streamCount struct {
	mu     sync.Mutex
	open   int
	closed bool
	ended  chan struct{}
}

func newStreamCount() *streamCount { return &streamCount{ended: make(chan struct{})} }

// enter reports whether a handler may start. One that does ends with leave.
func (c *streamCount) enter() bool {
	if c == nil {
		return true
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return false
	}
	c.open++
	return true
}

func (c *streamCount) leave() {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.open--
	if c.closed && c.open == 0 {
		close(c.ended)
	}
}

// close lets no more handlers start. ended is closed once the last one has returned.
func (c *streamCount) close() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return
	}
	c.closed = true
	if c.open == 0 {
		close(c.ended)
	}
}

// streamFinish ends a stream that has nothing left to do, or whose time is up. Unlike an abort it
// first sends what is queued and takes the answers the worker has sent.
type streamFinish struct {
	once sync.Once
	ch   chan struct{}
}

func newStreamFinish() *streamFinish { return &streamFinish{ch: make(chan struct{})} }

func (f *streamFinish) finish() { f.once.Do(func() { close(f.ch) }) }

func (f *streamFinish) finished() <-chan struct{} {
	if f == nil {
		return nil
	}
	return f.ch
}

// startDrain takes every worker out of service for good: none registers, and none is sent another
// task. The flag and the hand-over of a task take the same locks, so a task is sent before the flag
// or never.
func (r *ConnectionRegistry) startDrain() {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.isDraining() {
		return
	}
	close(r.draining)
	for _, w := range r.workers {
		r.drainLocked(w)
	}
}

func (r *ConnectionRegistry) isDraining() bool {
	select {
	case <-r.draining:
		return true
	default:
		return false
	}
}

// drainLocked keeps the stream and its tasks and lets it have no new one. Caller holds r.mu.
func (r *ConnectionRegistry) drainLocked(w *ConnectedWorker) {
	r.changeLocked(w, func() { w.Status = string(domain.WorkerStatusDraining) })
	w.handoff.drain()
}

// drainStream takes the worker of one stream out of service. It reports false when the stream is no
// longer the worker's, or drains already.
func (r *ConnectionRegistry) drainStream(w *ConnectedWorker) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.byToken[w.regToken] != w || w.Status == string(domain.WorkerStatusDraining) {
		return false
	}
	r.drainLocked(w)
	return true
}

// confirmDrain has the stream tell its worker that no assignment follows. The caller has stopped them
// before. A worker that asks again before the first answer is sent gets one answer.
func (w *ConnectedWorker) confirmDrain() {
	select {
	case w.confirm <- struct{}{}:
	default:
	}
}

// writeRow runs a registration from its entry in the registry to the write of the worker's row. A
// drain waits for those that began before it.
func (r *ConnectionRegistry) writeRow(register func() error) error {
	r.registering.RLock()
	defer r.registering.RUnlock()
	return register()
}

// awaitRegistrations returns once no registration is between its entry and its row. Those that began
// before the drain check it again after their write, and no other one gets in.
func (r *ConnectionRegistry) awaitRegistrations() {
	r.registering.Lock()
	defer r.registering.Unlock() //nolint:gocritic // Taking the lock is the wait; there is nothing to do under it.
}

// takeUnsent returns the tasks of every stream that were queued and not sent. None of them will be,
// because the streams drain.
func (r *ConnectionRegistry) takeUnsent() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	var unsent []string
	for _, w := range r.workers {
		unsent = append(unsent, w.unsentLocked()...)
	}
	return unsent
}

func (r *ConnectionRegistry) takeUnsentOf(w *ConnectedWorker) []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return w.unsentLocked()
}

// tellDraining queues the notice on every stream that has not had it. A stream whose queue is full
// gets it at a later call.
func (r *ConnectionRegistry) tellDraining(notice *workerv1.ServerMessage) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, w := range r.workers {
		if w.toldDraining {
			continue
		}
		select {
		case w.SendCh <- notice:
			w.toldDraining = true
		default:
		}
	}
}

// finishStreams ends the streams done picks, or all of them without one. done runs under the
// registry's lock.
func (r *ConnectionRegistry) finishStreams(done func(*ConnectedWorker) bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	for _, w := range r.workers {
		if done == nil || done(w) {
			w.ending.finish()
		}
	}
}

// waits reports whether a dispatch of this process waits for an answer of the worker.
func (r *ResultChannelRegistry) waits(projectID, workerID string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.byWorker[workerRegistryKey(projectID, workerID)]) > 0
}

// streamIdle reports whether a draining stream that had the notice has nothing left to do. A task
// counts as open until its answer is stored or its cancel is queued.
func (s *Server) streamIdle(w *ConnectedWorker) bool {
	if !w.toldDraining {
		return false
	}
	if s.delivery != nil {
		return w.takenOver && len(w.tasks) == 0
	}
	// A dispatch holds its slot from before it writes the task until it has the answer.
	return w.SlotsAvailable >= w.SlotsTotal && !s.resultChannels.waits(w.ProjectID, w.WorkerID)
}

func (s *Server) drainTimeout() time.Duration {
	if s.cfg == nil || s.cfg.WorkerDrainTimeout <= 0 {
		return defaultDrainTimeout
	}
	return s.cfg.WorkerDrainTimeout
}

// drain shuts the server down without losing a call. It returns once no handler runs and the gRPC
// server has stopped. The stream work has to go on until then: answers and cancels still pass.
func (s *Server) drain(ctx context.Context) {
	started := time.Now()
	deadline := started.Add(s.drainTimeout())
	graceCtx, endGrace := context.WithDeadline(ctx, deadline)
	defer endGrace()
	slog.InfoContext(ctx, "grpc server draining", "workers", len(s.registry.Snapshot()), "grace", s.drainTimeout().String())

	if s.health != nil {
		s.health.Shutdown()
	}
	s.streams.close()
	// Closes the listener and tells clients to open new streams elsewhere. Open ones go on.
	stopping := newServerLoops(ctx)
	stopped := make(chan struct{})
	stopping.start("grpc server graceful stop", func() {
		defer close(stopped)
		s.gs.GracefulStop()
	})
	defer stopping.wait(ctx)

	s.takeOutOfService(graceCtx)
	s.finishCalls(graceCtx, deadline)
	s.awaitHandlers(ctx)
	if s.delivery != nil {
		// An engine that read the workers before they were marked may have written a row since.
		s.delivery.giveBack(ctx)
	}

	closing := time.NewTimer(connectionsEndTimeout)
	defer closing.Stop()
	select {
	case <-stopped:
	case <-closing.C:
		slog.InfoContext(ctx, "grpc server closes the connections that are left")
		s.gs.Stop()
	}
	slog.InfoContext(ctx, "grpc server stopped", "took", time.Since(started).Round(time.Millisecond).String())
}

// takeOutOfService stops new calls: first here, then at the engines, and only then are the tasks that
// were not sent given back, so that no engine offers one to this process again.
func (s *Server) takeOutOfService(ctx context.Context) {
	if s.delivery == nil {
		s.registry.startDrain()
		s.registry.awaitRegistrations()
		// The dispatches of this process see the flag and take their unsent tasks back themselves. The
		// rows only tell people who look at them.
		s.liveness.flush(context.WithoutCancel(ctx), time.Now())
		return
	}
	// A claim under way queues or declines what it took before the flag is set.
	s.delivery.claiming.Lock()
	s.registry.startDrain()
	s.delivery.claiming.Unlock()
	s.registry.awaitRegistrations()
	for !s.markDraining(ctx) {
		retry := time.NewTimer(markRetryWait)
		select {
		case <-retry.C:
			continue
		case <-ctx.Done():
			retry.Stop()
		}
		break
	}
	s.delivery.startGivingBack()
	s.delivery.decline(context.WithoutCancel(ctx), s.registry.takeUnsent())
	s.delivery.giveBack(context.WithoutCancel(ctx))
}

// markDraining tells engines to choose other workers. It reports whether there is nothing more to try.
func (s *Server) markDraining(ctx context.Context) bool {
	ctx, cancel := context.WithTimeout(ctx, deliveryStatementTimeout)
	defer cancel()
	err := s.liveness.excluding(func() error {
		return s.delivery.store.MarkGatewayDraining(ctx, taskRoutingScope, s.delivery.gatewayID)
	})
	if err != nil {
		slog.WarnContext(ctx, "grpc server: workers not marked as draining, trying again", fieldError, err)
	}
	return err == nil
}

// finishCalls tells the workers, ends each stream once it has nothing left to do, and ends those that
// are left when the grace is over. Their cleanup gives up what their workers still had, and the runs
// are tried again with the same key.
func (s *Server) finishCalls(graceCtx context.Context, deadline time.Time) {
	look := time.NewTicker(drainLook)
	defer look.Stop()
	for {
		s.registry.tellDraining(&workerv1.ServerMessage{Payload: &workerv1.ServerMessage_Drain{Drain: &workerv1.DrainNotice{
			Reason: drainNoticeReason, GraceMs: max(time.Until(deadline).Milliseconds(), 0),
		}}})
		s.registry.finishStreams(s.streamIdle)
		select {
		case <-s.streams.ended:
			return
		case <-graceCtx.Done():
			if left := len(s.registry.Snapshot()); left > 0 {
				slog.WarnContext(graceCtx, "grpc server: the grace period is over with calls in flight; their runs are tried again",
					"workers", left)
			}
			s.registry.finishStreams(nil)
			return
		case <-look.C:
		}
	}
}

func (s *Server) awaitHandlers(ctx context.Context) {
	limit := time.NewTimer(handlersEndTimeout)
	defer limit.Stop()
	select {
	case <-s.streams.ended:
	case <-limit.C:
		slog.ErrorContext(ctx, "grpc server: stream handlers did not return", "workers", len(s.registry.Snapshot()))
	}
}

// drainStream takes a worker that shuts down out of service. The calls it has go on, and it ends the
// stream itself. The worker is told as soon as its stream sends no new call: that does not depend on
// the database, which only says so to engines.
func (s *workerService) drainStream(ctx context.Context, w *ConnectedWorker, reason string) {
	if w == nil {
		return
	}
	// A stream that another one replaced, or that drained before, sends no new call either.
	stopped := s.registry.drainStream(w)
	w.confirmDrain()
	if !stopped {
		return
	}
	slog.InfoContext(ctx, "grpc worker is shutting down; it gets no new calls",
		fieldWorkerID, w.WorkerID, fieldProjectID, w.ProjectID, "reason", truncateUTF8(reason, maxNameBytes))
	// The worker may close the stream right away.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), deliveryStatementTimeout)
	defer cancel()
	// A flush that read the stream before would make the worker active again.
	s.liveness.quiesce()
	scope, err := store.NewProjectScope(w.ProjectID)
	if err == nil {
		err = s.queries.MarkWorkerDraining(ctx, scope, s.gatewayID(), w.WorkerID, w.names())
	}
	if err != nil {
		slog.WarnContext(ctx, "grpc worker drain: not recorded, the next liveness flush does it",
			fieldWorkerID, w.WorkerID, fieldProjectID, w.ProjectID, fieldError, err)
	}
	if s.delivery != nil {
		s.delivery.decline(ctx, s.registry.takeUnsentOf(w))
	}
}
