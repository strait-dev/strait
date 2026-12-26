package workers

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"runtime/debug"
	"strings"
	"sync/atomic"
	"time"

	"google.golang.org/grpc/codes"

	"strait/internal/config"
	"strait/internal/domain"
	"strait/internal/pubsub"
	"strait/internal/store"
	"strait/internal/telemetry"
	workerv1 "strait/internal/workers/proto/workerv1"
	"strait/internal/workers/protocol"
)

// Resource bounds for incoming worker messages. Without these, a malicious or
// buggy worker can register with millions of queues / in-flight tasks /
// log lines and exhaust server memory or DB capacity.
const (
	maxWorkerIDLen       = 128
	maxQueuesPerWorker   = 64
	maxQueueNameBytes    = 128
	maxJobSlugsPerWorker = 256
	maxJobSlugBytes      = 128
	maxInFlightTasks     = 256
	maxLogMessageBytes   = 4096
	maxLogLevelBytes     = 32
	maxRunIDLen          = 128
	maxErrorMsgBytes     = 8192
	// maxSlotsPerWorker bounds the slots count a worker can advertise on
	// registration. reserveStream ranks by SlotsAvailable, so an
	// unbounded value lets a buggy or malicious worker monopolize dispatch
	// for its project. 1024 leaves several orders of magnitude of headroom
	// over realistic SDK concurrency (4 to 32 typical).
	maxSlotsPerWorker = protocol.MaxCredits
	// Bounds for unconstrained string fields a worker advertises on
	// registration. Without these a misbehaving SDK can register with
	// megabyte-scale Hostname/SDK metadata, bloating the in-memory registry,
	// the worker row, and any audit row that captures the registration.
	// Limits are generous against typical real values (POSIX HOST_NAME_MAX is
	// 255; SDK versions and language tokens are short identifiers).
	maxHostnameBytes                  = 255
	maxSDKVersionBytes                = 64
	maxSDKLanguageBytes               = 32
	maxNameBytes                      = 128
	maxRegistrationMetadataEntries    = 64
	maxRegistrationMetadataKeyBytes   = 64
	maxRegistrationMetadataValueBytes = 512
)

var (
	errForceDisconnected = &streamCloseError{
		code:   codes.Unavailable,
		reason: "forced",
		msg:    "force disconnected by API request",
		detail: workerv1.ErrorCode_ERROR_CODE_DISCONNECTED,
	}
	errAPIKeyRevoked = &streamCloseError{
		code:   codes.Unauthenticated,
		reason: "revoked",
		msg:    "api key revoked",
		detail: workerv1.ErrorCode_ERROR_CODE_CREDENTIAL_ENDED,
	}
	errAPIKeyExpired = &streamCloseError{
		code:   codes.Unauthenticated,
		reason: "expired",
		msg:    "api key expired",
		detail: workerv1.ErrorCode_ERROR_CODE_CREDENTIAL_ENDED,
	}
	errWorkerConnectionRenewalFailed = &streamCloseError{
		code:   codes.Unavailable,
		reason: "worker_connection_reservation_lost",
		msg:    "worker connection reservation renewal failed",
		detail: workerv1.ErrorCode_ERROR_CODE_UNAVAILABLE,
	}

	// errTaskResultNotStored closes a stream whose worker sent a result the
	// database did not take. The worker's assignments stay open for a while, so
	// the result is accepted when the worker reports it again.
	errTaskResultNotStored = &streamCloseError{
		code:   codes.Unavailable,
		reason: "result_not_stored",
		msg:    "a task result could not be stored; reconnect and report it in in_flight_tasks",
		detail: workerv1.ErrorCode_ERROR_CODE_UNAVAILABLE,
	}
)

// errRegistrationNotStored closes a stream whose worker the database does not know to be here.
var errRegistrationNotStored = &streamCloseError{
	code:   codes.Unavailable,
	reason: "registration_not_stored",
	msg:    "the registration could not be stored; reconnect",
	detail: workerv1.ErrorCode_ERROR_CODE_UNAVAILABLE,
}

func workerDisconnectChannel(projectID, workerID string) string {
	return "worker:disconnect:" + projectID + ":" + workerID
}

func workerDisconnectAckChannel(projectID, workerID string) string {
	return "worker:disconnect_ack:" + projectID + ":" + workerID
}

// workerService implements workerv1.WorkerServiceServer.
type workerService struct {
	queries         *store.Queries
	pub             pubsub.Publisher
	registry        *ConnectionRegistry
	cfg             *config.Config
	resultChannels  *ResultChannelRegistry
	runFinalizer    *atomic.Value
	authLimiter     grpcAuthLimiter
	apiKeyResolver  apiKeyResolver
	connectionLimit ConnectionLimit
	readyRunQueue   ReadyRunEnqueuer
	// apiKeyByID replaces the database read that follows a gap in the control
	// channels. It bypasses the auth cache, which may predate a revocation.
	apiKeyByID func(ctx context.Context, projectID, apiKeyID string) (*domain.APIKey, error)
	// tokenSigningKey signs the connection tokens. It is the key of the run tokens.
	tokenSigningKey string
	// tokenTTL, registrationTimeout and releases replace the defaults in tests.
	tokenTTL            time.Duration
	registrationTimeout time.Duration
	releases            *protocol.Releases
	// liveness records heartbeats and renews connection reservations for the
	// streams of this node. A nil workerLiveness records nothing.
	liveness *workerLiveness
	// logs batches log line publishes for this node. A nil logPublisher
	// publishes each line as it arrives.
	logs *logPublisher
	// acks holds the acknowledgements of this node until they are written.
	acks *taskAcks
	// audit commits the worker lifecycle audit events of this node in groups. A nil auditGroup
	// appends each event on its own.
	audit *auditGroup
	// resultRetryWindow bounds the tries to store one worker result. Zero uses
	// the default.
	resultRetryWindow time.Duration
	// answers stores the results of this node that a dispatch waits for, many to a statement. With a nil one each
	// has its own.
	answers *answerRecorder
	// besideLoop holds a place for each result of this node being handled beside its stream's receive loop.
	besideLoop *resultPlaces
	// stepSaveWrites holds a token for each step save of this node being written. With a nil channel the
	// saves of a stream are bounded only by maxStreamStepSaves.
	stepSaveWrites chan struct{}
	// delivery sends the workers of this process the tasks other processes addressed to it. It is
	// nil in a process that dispatches to its workers itself.
	delivery *delivery
	// notifyEngine wakes the engine of another process. Without it engines poll.
	notifyEngine func(channel string)
	// stepSaver saves the steps of workflow calls. Without it a step save is answered as unavailable.
	stepSaver StepSaver
	// streams counts the open streams of this process. A nil streamCount admits every stream.
	streams *streamCount
}

type workerStreamLoopConfig struct {
	loops                       streamLoops
	handlerGate                 *streamHandlerGate
	ctx                         context.Context //nolint:containedctx // Lives exactly as long as the one stream loop it configures.
	stream                      workerv1.WorkerService_StreamTasksServer
	registered                  registeredWorkerStream
	registration                *workerv1.WorkerRegistration
	projectID                   string
	apiKeyID                    string
	apiKeyExpiresAt             time.Time
	apiKeyHasExpiry             bool
	revokeKeySub                *pubsub.Subscription
	expireKeySub                *pubsub.Subscription
	closeRevokeSubOnEarlyReturn *bool
	closeExpireSubOnEarlyReturn *bool
}

//nolint:maintidx // The goroutines of a stream start in one place, each under its own condition.
func (s *workerService) runWorkerStreamLoops(cfg workerStreamLoopConfig) error {
	reg := cfg.registration
	disconnectSub := s.subscribeWorkerDisconnect(cfg.ctx, cfg.projectID, reg.GetWorkerId())

	// The listeners end with listenCtx, so they are waited for here. The send
	// and receive loops block on the transport, which only the return of the
	// handler ends, so waiting for them here could not return.
	listenCtx, stopListeners := context.WithCancel(cfg.ctx)
	listeners := &streamListeners{loops: cfg.loops}
	defer listeners.wait()
	defer stopListeners()
	watchesKey := cfg.apiKeyHasExpiry || cfg.expireKeySub != nil || cfg.registered.worker.token != nil
	// One extra slot: the send stall watchdog reports from a timer callback in
	// addition to the loop goroutines, and none of them may ever block. A result handled beside
	// the loop reports without waiting for room: a full channel ends the stream as well.
	streamErr := make(chan error, workerStreamGoroutineCount(cfg.revokeKeySub, watchesKey)+1)

	var disconnects <-chan []byte
	if disconnectSub != nil {
		defer disconnectSub.Close()
		disconnects = disconnectSub.Ch
	}
	if cfg.revokeKeySub != nil {
		*cfg.closeRevokeSubOnEarlyReturn = false
	}
	if watchesKey {
		*cfg.closeExpireSubOnEarlyReturn = false
	}
	if cfg.revokeKeySub != nil || watchesKey {
		s.listenForAPIKey(listenCtx, listeners, streamErr, cfg.revokeKeySub, cfg.expireKeySub, cfg.apiKeyExpiresAt, cfg.apiKeyHasExpiry, cfg.registered.worker, cfg.apiKeyID, reg.GetWorkerId(), cfg.projectID)
	}
	cw := cfg.registered.worker
	startWorkerSendLoop(cfg.ctx, cfg.loops, streamErr, cfg.registered.sendCh, cfg.stream,
		withSendAbort(cw.abortCh, cw.abortReason),
		withSendHandoff(cw.handoff),
		withSendFinish(cw.ending.finished()),
		withSendConfirm(cw.confirm),
	)
	guard := newWorkerStreamGuardForWorker(cw)
	guard.answer = func(refusal *workerv1.ErrorDetail) { s.sendError(cfg.projectID, reg.GetWorkerId(), refusal) }
	s.startWorkerRecvLoop(
		cfg.ctx,
		cfg.handlerGate,
		cfg.loops,
		streamErr,
		cfg.stream,
		reg.GetWorkerId(),
		cfg.projectID,
		guard,
	)
	firstErr := streamEnd(streamErr, cw.ending.finished(), disconnects)
	if errors.Is(firstErr, errForceDisconnected) {
		slog.Info("grpc worker force-disconnect received", fieldWorkerID, reg.GetWorkerId(), fieldProjectID, cfg.projectID)
	}
	s.declineUnsent(cfg.ctx, cw)
	if errors.Is(firstErr, errGatewayDraining) {
		// The worker may have sent an answer just before. It counts if it has reached this process.
		cfg.handlerGate.awaitRecvIdle(recvQuiet, recvQuietLimit)
	}
	if workerStreamEndedByTransport(cfg.ctx, firstErr) {
		// The send loop or a listener can report the end of the stream before
		// the receive loop has read a result that arrived ahead of the close.
		// Let the receive loop read what the transport still holds so cleanup
		// does not requeue a run whose result is already on the wire.
		if !cfg.handlerGate.awaitRecvDone(workerRecvDrainTimeout) {
			slog.Warn("grpc worker stream: receive loop still reading after drain timeout",
				fieldWorkerID, reg.GetWorkerId(),
				fieldProjectID, cfg.projectID,
			)
		}
	}
	return firstErr
}

// declineUnsent stops a stream of a gateway from sending tasks and gives those it never sent back to their
// engines. It does so in the worker's turn: a registration that settled the calls of earlier streams
// between the two steps would take these for calls the worker lost, and their runs would pay an attempt.
func (s *workerService) declineUnsent(ctx context.Context, w *ConnectedWorker) {
	if s.delivery == nil {
		return
	}
	w.handoff.lose()
	if !s.registry.holdsUnsent(w) {
		return
	}
	ctx = context.WithoutCancel(ctx)
	// Before the turn: a drain gives nothing back until no registration is under way.
	s.delivery.awaitGivingBack(ctx)
	defer s.registry.takeTurn(w.ProjectID, w.WorkerID)()
	s.delivery.decline(ctx, s.registry.endDelivery(w))
}

// streamEnd waits for the end of the stream and returns why the stream ends. A worker that does not
// read cannot hold up a server that wants to finish the stream. The handler has nothing else to do
// meanwhile, so it listens for a forced disconnect itself: a goroutine for that costs every idle stream
// about 4 KB.
func streamEnd(streamErr <-chan error, finish <-chan struct{}, disconnects <-chan []byte) error {
	var flushed <-chan time.Time
	for {
		select {
		case err := <-streamErr:
			return err
		case _, ok := <-disconnects:
			if ok {
				return errForceDisconnected
			}
			disconnects = nil // A subscription that ended says nothing about the worker.
		case <-finish:
			finish, flushed = nil, time.After(streamFlushTimeout)
		case <-flushed:
			return errGatewayDraining
		}
	}
}

// workerStreamEndedByTransport reports whether the stream ended because the
// worker or the connection went away, as opposed to the server closing it on
// purpose. Server-initiated ends leave the receive loop blocked on a live
// stream until the handler returns, so waiting for it would only delay cleanup.
func workerStreamEndedByTransport(ctx context.Context, err error) bool {
	// A typed close (revoked key, stalled reader, silent stream, undeliverable
	// cancel, malformed messages) is the gateway closing the stream on purpose.
	if _, ok := errors.AsType[*streamCloseError](err); ok {
		return false
	}
	return err != nil || ctx.Err() != nil
}

func (s *workerService) subscribeWorkerDisconnect(ctx context.Context, projectID, workerID string) *pubsub.Subscription {
	disconnectSub, err := s.pub.Subscribe(ctx, workerDisconnectChannel(projectID, workerID))
	if err != nil {
		slog.Warn("grpc: failed to subscribe to disconnect channel",
			fieldWorkerID, workerID,
			fieldError, err,
		)
		return nil
	}
	return disconnectSub
}

func workerStreamGoroutineCount(revokeKeySub *pubsub.Subscription, hasExpiry bool) int {
	goroutineCount := 2
	if revokeKeySub != nil || hasExpiry {
		goroutineCount++
	}
	return goroutineCount
}

//nolint:gocognit,maintidx // Stream guard and message handling of the durability path stay together.
func (s *workerService) startWorkerRecvLoop(
	ctx context.Context,
	gate *streamHandlerGate,
	loops loopGroup,
	streamErr chan<- error,
	stream workerv1.WorkerService_StreamTasksServer,
	workerID string,
	projectID string,
	guard *workerStreamGuard,
) {
	var results storingResults
	saves := newStreamSaves()
	goStreamLoop(loops, loopReceive, reportStreamEnd(streamErr), func() {
		defer gate.markRecvDone()
		for {
			gate.receiving(true)
			msg, err := stream.Recv()
			gate.receiving(false)
			if err != nil {
				streamErr <- err
				return
			}
			handle, closeErr := guard.admit(ctx, workerID, msg)
			if closeErr != nil {
				streamErr <- closeErr
				return
			}
			if !handle {
				continue
			}
			readRunID(msg)
			// What a worker sends for one run is handled in the order it was sent.
			results.wait(runIDOf(msg))
			if s.beside(ctx, gate, loops, saves, streamErr, workerID, projectID, msg) {
				continue
			}
			if !gate.enter() {
				return
			}
			handleNext := func() (stored bool) {
				defer gate.leave()
				return s.handleStreamMessage(ctx, gate, guard.worker, workerID, projectID, msg)
			}
			if giveBack, ok := s.placeBeside(msg.GetTaskResult()); ok {
				stored := results.begin(runIDOf(msg))
				goStreamLoop(loops, loopResult, reportStreamEnd(streamErr), func() {
					defer giveBack()
					defer stored()
					// The result is parked until the last save of its run ends: a worker sends no outcome
					// while a save is in flight, and one that does must not overtake it.
					saves.wait(runIDOf(msg))
					if !handleNext() {
						reportStreamEnd(streamErr)(errTaskResultNotStored)
					}
				})
				continue
			}
			if msg.GetTaskResult() != nil {
				// There is no place beside the loop: it holds the result itself, as it stores it below.
				saves.wait(runIDOf(msg))
			}
			if !handleNext() {
				streamErr <- errTaskResultNotStored
				return
			}
		}
	})
}

// handleStreamMessage handles one message inside the gate. It reports false when
// the message was a result that could not be stored.
func (s *workerService) handleStreamMessage(
	ctx context.Context, gate *streamHandlerGate, worker *ConnectedWorker, workerID, projectID string, msg *workerv1.WorkerMessage,
) bool {
	if drain := msg.GetDrain(); drain != nil {
		// Named by its registration: the worker may have a newer stream.
		telemetry.RunRecovered("grpc worker drain request", func() {
			ctx, span := s.startMessageSpan(ctx, workerMessageDrain, projectID, workerID, "")
			defer span.End()
			s.drainStream(ctx, worker, drain.GetReason())
		})
		return true
	}
	if credits := msg.GetCredits(); credits != nil {
		// Named by its registration too: a late message must not change the slots of a newer stream.
		if s.registry.setCredits(worker, credits.GetTotal()) {
			slog.Debug("grpc worker credits changed", fieldWorkerID, workerID, fieldProjectID, projectID, "total", credits.GetTotal())
		}
		return true
	}
	err := s.handleWorkerMessageRecovered(ctx, workerID, projectID, msg)
	if err == nil {
		return true
	}
	slog.Warn("grpc handle worker message error", fieldWorkerID, workerID, fieldError, err)
	if errors.Is(err, errTaskResultNotStored) {
		gate.markResultUnstored()
		return false
	}
	return true
}

// handleWorkerMessageRecovered runs one message handler and turns a panic into
// an error, so a defect in one handler does not close the stream or touch any
// other worker. The panic is logged with its stack; the message value is not.
func (s *workerService) handleWorkerMessageRecovered(
	ctx context.Context,
	workerID, projectID string,
	msg *workerv1.WorkerMessage,
) (err error) {
	defer func() {
		if r := recover(); r != nil {
			slog.Error("grpc worker message handler panicked; stream stays open",
				fieldWorkerID, workerID,
				fieldProjectID, projectID,
				"message", string(workerMessageKindOf(msg)),
				"panic", r,
				"stack", string(debug.Stack()),
			)
			err = fmt.Errorf("worker message handler panicked: %v", r)
		}
	}()
	return s.handleWorkerMessage(ctx, workerID, projectID, msg)
}

func streamDisconnectReason(err error) string {
	var closeErr *streamCloseError
	switch {
	case errors.As(err, &closeErr):
		return closeErr.reason
	case err == nil:
		return "graceful"
	case errors.Is(err, context.DeadlineExceeded):
		return "timeout"
	case errors.Is(err, context.Canceled):
		return "graceful"
	default:
		return fieldError
	}
}

// cleanupRegistration performs stream-exit cleanup only for the connection
// that still owns the live registry entry. Stale streams from same-ID
// reconnect races must not mark a replacement worker offline or requeue its
// assignments.
func (s *workerService) cleanupRegistration(projectID, workerID string, token uint64) {
	if w, done := s.beginEnd(projectID, workerID, token); w != nil {
		defer done()
		s.finalizeDisconnect(w)
	}
}

// beginEnd takes a stream that is over out of the registry. The caller writes its end and then calls done,
// and until then the worker does not register here again. It returns nil when the worker has a newer
// stream: that one has taken over what this one leaves, and nothing of this one is left to write.
func (s *workerService) beginEnd(projectID, workerID string, token uint64) (w *ConnectedWorker, done func()) {
	w = s.registry.retire(token)
	if w == nil {
		return nil, nil
	}
	// A flush that read the stream before would mark the worker active again if it wrote after the end. It
	// may take seconds, and a worker that connects meanwhile does not wait for it.
	s.liveness.quiesce()
	done = s.registry.takeTurn(projectID, workerID)
	if !s.registry.Deregister(workerID, token) {
		done()
		return nil, nil
	}
	return w, done
}

// releaseLostStream is cleanupRegistration for a stream whose worker still has
// a result to report. Requeueing its open tasks would refuse that result and run
// finished work again, so they stay open: the worker's reconnect settles them,
// and a dispatch that is not answered in time requeues its own.
func (s *workerService) releaseLostStream(ctx context.Context, projectID string, worker *ConnectedWorker) {
	s.declineUnsent(ctx, worker)
	if w, done := s.beginEnd(projectID, worker.WorkerID, worker.regToken); w != nil {
		defer done()
		worker.handoff.lose()
		// Engines of other processes wait this much longer for what the worker has to report.
		var grace time.Duration
		if s.delivery != nil {
			grace = defaultLostStreamGrace
		}
		//nolint:contextcheck // the end is written although the context of the stream is over
		s.recordDisconnect(worker, grace, worker.announced.Load())
	}
}

// workerRecvDrainTimeout bounds how long cleanup waits for the receive loop to
// read the messages a closed stream still holds. A closed transport returns
// them and then an error within milliseconds; the bound only guards against a
// receive loop that does not return.
const workerRecvDrainTimeout = 2 * time.Second

// handleWorkerMessage dispatches an incoming WorkerMessage to the appropriate handler.
func (s *workerService) handleWorkerMessage(ctx context.Context, workerID, projectID string, msg *workerv1.WorkerMessage) error {
	switch p := msg.GetPayload().(type) {
	case *workerv1.WorkerMessage_Heartbeat:
		s.handleHeartbeat(workerID, projectID, p.Heartbeat) //nolint:nilaway // the type switch matched a non-nil oneof wrapper
		return nil
	case *workerv1.WorkerMessage_TaskResult:
		return s.handleTaskResult(ctx, workerID, projectID, p.TaskResult)
	case *workerv1.WorkerMessage_LogLine:
		return s.handleLogLine(ctx, workerID, projectID, p.LogLine)
	case *workerv1.WorkerMessage_Ack:
		s.handleAck(ctx, workerID, projectID, p.Ack)
		return nil
	case *workerv1.WorkerMessage_StepSave:
		s.handleStepSave(ctx, workerID, projectID, p.StepSave)
		return nil
	case *workerv1.WorkerMessage_Registration, *workerv1.WorkerMessage_TokenRefresh:
		// The guard of the receive loop drops a second registration and hands a
		// token refresh to the goroutine that owns the token. The loop takes a
		// drain request itself.
		return nil
	default:
		return nil
	}
}

// allowedWorkerLogLevels is the set of log levels a worker may report. Anything
// else is normalized to "info".
var allowedWorkerLogLevels = map[string]struct{}{
	"trace": {}, "debug": {}, "info": {}, "warn": {}, "warning": {}, fieldError: {}, "fatal": {},
}

func normalizeWorkerLogLevel(level string) string {
	l := strings.ToLower(strings.TrimSpace(level))
	if _, ok := allowedWorkerLogLevels[l]; ok {
		return l
	}
	return "info"
}

// sanitizeWorkerLogTimestamp returns the worker-provided millisecond timestamp
// when it is within a plausible window of now, otherwise the server's current
// time. Bounds reject non-positive, far-future, and stale/replayed timestamps.
func sanitizeWorkerLogTimestamp(tsMillis int64, now time.Time) int64 {
	const maxFutureSkewMs = int64(24 * 60 * 60 * 1000)   // 1 day
	const maxPastAgeMs = int64(30 * 24 * 60 * 60 * 1000) // 30 days
	nowMs := now.UnixMilli()
	if tsMillis <= 0 || tsMillis > nowMs+maxFutureSkewMs || tsMillis < nowMs-maxPastAgeMs {
		return nowMs
	}
	return tsMillis
}

// handleLogLine publishes a worker log line to the per-run pub/sub channel.
//
// Adversarial guard: the worker may only emit logs for runs assigned to it
// via worker_tasks (the same row written by WorkerDispatch). Without this
// check, a worker authenticated to project A could publish forged log lines
// to any run in any project, visible via the SSE log stream.
func (s *workerService) handleLogLine(ctx context.Context, workerID, projectID string, ll *workerv1.LogLine) error {
	if ll == nil || ll.GetRunId() == "" {
		return nil
	}
	if len(ll.GetRunId()) > maxRunIDLen {
		slog.Warn("grpc log line: run_id exceeds bound, rejecting",
			fieldWorkerID, workerID, "run_id_len", len(ll.GetRunId()))
		return nil
	}
	if !s.ownsLogRun(ctx, workerID, projectID, ll.GetRunId()) {
		return nil
	}
	msg := truncateUTF8(ll.GetMessage(), maxLogMessageBytes)
	level := truncateUTF8(ll.GetLevel(), maxLogLevelBytes)
	// Worker-supplied level is free-form over the wire; normalize it to a known
	// allowlist so a hostile worker cannot inject arbitrary level strings that
	// downstream SSE consumers might mis-render or use to spoof severity.
	level = normalizeWorkerLogLevel(level)
	type logLineEvent struct {
		RunID     string `json:"run_id"`
		Level     string `json:"level"`
		Message   string `json:"message"`
		Timestamp int64  `json:"timestamp_unix_ms"`
	}
	payload, _ := json.Marshal(logLineEvent{ //nolint:errchkjson // Strings and an integer always marshal.
		RunID:   publicRunID(ll.GetRunId()),
		Level:   level,
		Message: msg,
		// The time is fully worker-controlled; clamp implausible values
		// (non-positive, far-future, or stale/replayed) to server time so they
		// cannot corrupt downstream ordering.
		Timestamp: sanitizeWorkerLogTimestamp(loggedAtUnixMs(ll), time.Now()),
	})
	channel := grpcWorkerLogChannel(ll.GetRunId())
	if s.logs != nil {
		s.logs.enqueue(ctx, pubsub.PubSubMessage{Channel: channel, Data: payload})
		return nil
	}
	if err := s.pub.Publish(ctx, channel, payload); err != nil {
		slog.Warn("grpc log line publish failed", "run_id", ll.GetRunId(), fieldError, err)
	}
	return nil
}

// ownsLogRun reports whether the worker may publish log lines for the run. A
// run dispatched to this stream needs no query. Any other run, such as one a
// reconnect brought from another node, is checked against worker_tasks, and the
// answer is reused for logOwnershipTTL. A lookup that fails drops the line and pauses the lookups of the
// stream, so a database that is away holds up its heartbeats for logLookupTimeout at a time.
func (s *workerService) ownsLogRun(ctx context.Context, workerID, projectID, runID string) bool {
	runs := s.registry.runsOf(projectID, workerID)
	if owned, known := runs.check(runID, time.Now()); known {
		return owned
	}
	lookup, cancel := context.WithTimeout(ctx, logLookupTimeout)
	defer cancel()
	taskRow, err := s.queries.GetOpenWorkerTaskByRunID(lookup, workerID, projectID, runID)
	if err != nil {
		runs.pause(time.Now())
		slog.WarnContext(ctx, "grpc log line: ownership lookup failed",
			fieldWorkerID, workerID, "run_id", runID, fieldError, err)
		return false
	}
	runs.remember(runID, taskRow != nil, time.Now())
	if taskRow == nil {
		slog.WarnContext(ctx, "grpc log line: rejecting, run not assigned to this worker",
			fieldWorkerID, workerID, "run_id", runID)
		return false
	}
	return true
}

// loggedAtUnixMs is when the worker says it logged the line. logged_at wins over the older field.
func loggedAtUnixMs(ll *workerv1.LogLine) int64 {
	if at := ll.GetLoggedAt(); at != nil {
		return at.AsTime().UnixMilli()
	}
	return ll.GetTimestampUnixMs()
}

func grpcWorkerLogChannel(runID string) string {
	return "worker:log:" + runID
}

// finalizeDisconnect runs the post-stream cleanup writes: mark the worker
// offline in the workers table, then emit the disconnect audit event.
//
// The stream's ctx is cancelled by the time the deferred cleanup fires (that
// cancellation is precisely how we exit), so any DB call using it would fail
// with context canceled. We allocate a fresh background context with a short
// timeout so the offline transition and audit row still land; without this,
// the workers row stays in `active` forever after a clean disconnect and the
// audit log is missing the disconnect event entirely.
func (s *workerService) finalizeDisconnect(w *ConnectedWorker) {
	if s.delivery != nil {
		s.recordDisconnect(w, 0, true)
		return
	}
	projectID, workerID := w.ProjectID, w.WorkerID
	ctx, cancel := context.WithTimeout(store.ProjectScopedContext(context.Background(), projectID), 5*time.Second)
	defer cancel()
	reason := "worker disconnected before reporting result"
	if lost, err := s.queries.RequeueOpenWorkerTasks(ctx, workerID, projectID, reason, w.names()...); err != nil {
		slog.Warn("grpc worker disconnect: failed to requeue open tasks",
			fieldWorkerID, workerID,
			fieldProjectID, projectID,
			fieldError, err,
		)
	} else if lost.Tasks > 0 {
		// Release dispatchers still waiting on this worker so the requeued
		// runs can be dispatched again instead of failing on the old waiter.
		if s.resultChannels != nil {
			s.resultChannels.AbortWorker(projectID, workerID)
		}
		slog.Info("grpc worker disconnect: requeued open tasks",
			fieldWorkerID, workerID,
			fieldProjectID, projectID,
			"task_count", lost.Tasks,
		)
		s.enqueueRecoveredWorkerRuns(ctx, lost.RequeuedRunIDs)
	}
	// What is still open is left to its dispatch: the worker has connected to another process and may
	// answer there, or the statement failed.
	w.handoff.lose()
	s.recordDisconnect(w, 0, true)
}

// recordDisconnect takes the worker out of service and announces that its stream ended. The audit log is
// told only of a worker it knows as connected: the streams that are refused during an outage would
// otherwise each leave an event that waits for the database.
func (s *workerService) recordDisconnect(w *ConnectedWorker, grace time.Duration, announced bool) {
	projectID, workerID := w.ProjectID, w.WorkerID
	if err := s.endStream(w, grace); err != nil {
		slog.Warn("grpc worker disconnect: failed to mark offline",
			fieldWorkerID, workerID, fieldError, err)
	}
	ctx, cancel := context.WithTimeout(store.ProjectScopedContext(context.Background(), projectID), 5*time.Second)
	defer cancel()
	ackChannel := workerDisconnectAckChannel(projectID, workerID)
	if err := s.pub.Publish(ctx, ackChannel, []byte(workerID)); err != nil {
		slog.Warn("grpc worker disconnect: failed to publish ack",
			fieldWorkerID, workerID,
			fieldProjectID, projectID,
			fieldError, err,
		)
	}
	if announced {
		s.emitWorkerAudit(ctx, domain.AuditActionWorkerDisconnected, projectID, workerID, map[string]any{
			fieldWorkerID: workerID,
		})
	}
	slog.Info("grpc worker disconnected", fieldWorkerID, workerID, fieldProjectID, projectID)
}

func (s *workerService) enqueueRecoveredWorkerRuns(ctx context.Context, runIDs []string) {
	if s == nil {
		return
	}
	enqueueRecoveredWorkerRuns(ctx, s.queries, s.readyRunQueue, runIDs, "grpc worker disconnect")
}

type recoveredRunLoader interface {
	GetRunsByIDs(ctx context.Context, ids []string) (map[string]*domain.JobRun, error)
}

func enqueueRecoveredWorkerRuns(ctx context.Context, q recoveredRunLoader, readyRunQueue ReadyRunEnqueuer, runIDs []string, logPrefix string) {
	if q == nil || readyRunQueue == nil || len(runIDs) == 0 {
		return
	}
	runs, err := q.GetRunsByIDs(ctx, runIDs)
	if err != nil {
		slog.Warn(logPrefix+": failed to load recovered runs",
			"run_count", len(runIDs),
			fieldError, err,
		)
		return
	}
	for _, runID := range runIDs {
		run := runs[runID]
		if run == nil || run.Status != domain.RunStateQueued {
			continue
		}
		if err := readyRunQueue.EnqueueExisting(ctx, run); err != nil {
			slog.Warn(logPrefix+": failed to enqueue recovered run",
				"run_id", runID,
				fieldProjectID, run.ProjectID,
				fieldError, err,
			)
		}
	}
}

// appendWorkerAudit returns once the event is committed to its project's chain, alone or in a
// group with the events other streams submitted at the same time, or once it is known that the event
// waits for the database or is lost.
func (s *workerService) appendWorkerAudit(ctx context.Context, ev *domain.AuditEvent) error {
	if s.audit != nil {
		return s.audit.submit(ctx, ev)
	}
	return newAuditGroup(s.queries).submit(ctx, ev)
}

// emitWorkerAudit writes an audit event for a worker lifecycle transition. A failure does
// not abort the caller, and while the database is away the event is written later. So a caller that can
// still refuse its stream must not call it yet.
func (s *workerService) emitWorkerAudit(ctx context.Context, action, projectID, workerID string, details map[string]any) {
	raw, err := json.Marshal(details)
	if err != nil {
		slog.Warn("grpc audit: marshal details failed", fieldError, err)
		return
	}
	ev := &domain.AuditEvent{
		ProjectID:    projectID,
		ActorID:      "worker:" + workerID,
		ActorType:    "worker",
		Action:       action,
		ResourceType: "worker",
		ResourceID:   workerID,
		Details:      json.RawMessage(raw),
		CreatedAt:    time.Now(),
	}
	// The committer logs an event that is lost, whole. Any other error means that the event still waits.
	_ = s.appendWorkerAudit(ctx, ev)
}
