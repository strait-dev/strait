package workers

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"runtime/debug"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/sourcegraph/conc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"strait/internal/config"
	"strait/internal/dispatch/workertask"
	"strait/internal/domain"
	"strait/internal/pubsub"
	"strait/internal/store"
	workerv1 "strait/internal/workers/proto/workerv1"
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
	// registration. reserveStreamForQueue ranks by SlotsAvailable, so an
	// unbounded value lets a buggy or malicious worker monopolize dispatch
	// for its project. 1024 leaves several orders of magnitude of headroom
	// over realistic SDK concurrency (4 to 32 typical).
	maxSlotsPerWorker = 1024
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
	errForceDisconnected             = errors.New("force disconnected by API request")
	errAPIKeyRevoked                 = errors.New("api key revoked")
	errAPIKeyExpired                 = errors.New("api key expired")
	errWorkerConnectionRenewalFailed = errors.New("worker connection reservation renewal failed")

	// errTaskResultNotStored closes a stream whose worker sent a result the
	// database did not take. The worker's assignments stay open for a while, so
	// the result is accepted when the worker reports it again.
	errTaskResultNotStored = &streamCloseError{
		code:   codes.Unavailable,
		reason: "result_not_stored",
		msg:    "a task result could not be stored; reconnect and report it in in_flight_tasks",
	}
)

func workerDisconnectChannel(projectID, workerID string) string {
	return "worker:disconnect:" + projectID + ":" + workerID
}

func workerDisconnectAckChannel(projectID, workerID string) string {
	return "worker:disconnect_ack:" + projectID + ":" + workerID
}

func apiKeyRevokedChannel(apiKeyID string) string {
	return "apikey:revoked:" + apiKeyID
}

func apiKeyExpiresChannel(apiKeyID string) string {
	return "apikey:expires:" + apiKeyID
}

func subscribeRequiredWorkerControlChannel(ctx context.Context, pub pubsub.Publisher, channel, purpose string) (*pubsub.Subscription, error) {
	if pub == nil {
		return nil, status.Errorf(codes.Unavailable, "worker stream %s subscription unavailable", purpose)
	}
	sub, err := pub.Subscribe(ctx, channel)
	if err != nil {
		return nil, status.Errorf(codes.Unavailable, "worker stream %s subscription failed: %v", purpose, err)
	}
	if sub == nil {
		err = errors.New("nil subscription")
		return nil, status.Errorf(codes.Unavailable, "worker stream %s subscription failed: %v", purpose, err)
	}
	return sub, nil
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
	// liveness records heartbeats and renews connection reservations for the
	// streams of this node. A nil workerLiveness records nothing.
	liveness *workerLiveness
	// logs batches log line publishes for this node. A nil logPublisher
	// publishes each line as it arrives.
	logs *logPublisher
	// audit commits the worker lifecycle audit events of this node in groups. A nil auditGroup
	// appends each event on its own.
	audit *auditGroup
	// resultRetryWindow bounds the tries to store one worker result. Zero uses
	// the default.
	resultRetryWindow time.Duration
	// resultWrites holds a token for each result of this node being stored beside
	// its stream's receive loop. With a nil channel every result is stored by the
	// loop itself.
	resultWrites chan struct{}
}

// StreamTasks is the bidirectional streaming RPC between the server and a worker SDK.
//
// Protocol:
//  1. Client sends WorkerRegistration as first message.
//  2. Server registers the worker and begins dispatching TaskAssignment messages.
//  3. Client sends Heartbeat periodically, which renews its stream lease.
//  4. Client sends TaskResult when a run completes or fails.
//  5. Client sends LogLine for in-flight run logs.
//  6. On disconnect: server deregisters the worker and emits an audit event.
//
//nolint:gocognit,gocyclo,maintidx,cyclop // Authentication, registration and cleanup of a worker stream stay in order.
func (s *workerService) StreamTasks(stream workerv1.WorkerService_StreamTasksServer) error {
	ctx := stream.Context()

	// Authenticate the connecting worker via the Bearer API key in gRPC metadata.
	apiKey, err := resolveAPIKeyFromContextWithLimitAndResolver(ctx, s.apiKeyLookupResolver(), s.authLimiter)
	if err != nil {
		return err
	}
	ctx = withAPIKeyContext(ctx, apiKey)
	projectID := apiKey.ProjectID
	pendingProjectID := projectID
	pendingAPIKeyID := apiKey.ID
	apiKeyExpiresAt, apiKeyHasExpiry := APIKeyExpiresAtFromContext(ctx)

	releasePending, err := s.reservePendingWorkerStream(pendingProjectID, pendingAPIKeyID)
	if err != nil {
		return err
	}
	defer func() {
		if releasePending != nil {
			releasePending()
		}
	}()

	var revokeKeySub *pubsub.Subscription
	var expireKeySub *pubsub.Subscription
	closeRevokeSubOnEarlyReturn := true
	closeExpireSubOnEarlyReturn := true
	defer func() {
		if closeRevokeSubOnEarlyReturn && revokeKeySub != nil {
			revokeKeySub.Close()
		}
		if closeExpireSubOnEarlyReturn && expireKeySub != nil {
			expireKeySub.Close()
		}
	}()
	revokeKeySub, expireKeySub, err = s.ensureAPIKeyControlSubscriptions(ctx, apiKey.ID, revokeKeySub, expireKeySub)
	if err != nil {
		return err
	}

	firstMsg, err := recvWorkerRegistrationMessage(ctx, stream, revokeKeySub, apiKey.ID, apiKeyExpiresAt, apiKeyHasExpiry)
	if err != nil {
		if errors.Is(err, errAPIKeyRevoked) || errors.Is(err, errAPIKeyExpired) {
			return err
		}
		// A transport status, such as ResourceExhausted for an oversize message,
		// is the typed reason the worker can act on; keep it.
		if _, isStatus := status.FromError(err); isStatus && status.Code(err) != codes.OK {
			return err
		}
		return status.Errorf(codes.Internal, "recv registration: %v", err)
	}
	apiKey, err = resolveAPIKeyFromContextWithResolver(ctx, s.apiKeyLookupResolver())
	if err != nil {
		return err
	}
	ctx = withAPIKeyContext(ctx, apiKey)
	projectID = apiKey.ProjectID
	apiKeyExpiresAt, apiKeyHasExpiry = APIKeyExpiresAtFromContext(ctx)
	revokeKeySub, expireKeySub, err = s.ensureAPIKeyControlSubscriptions(ctx, apiKey.ID, revokeKeySub, expireKeySub)
	if err != nil {
		return err
	}
	reg, err := workerRegistrationFromFirstMessage(firstMsg)
	if err != nil {
		return err
	}
	if err := validateRegistration(reg); err != nil {
		return err
	}
	configureGRPCSentryWorkerScope(ctx, reg.GetWorkerId(), reg.GetName(), reg.GetHostname(), reg.GetSdkLanguage(), reg.GetSdkVersion())

	registered, releaseWorkerConnection, err := s.registerWorkerStream(ctx, apiKey, projectID, reg, pendingProjectID, pendingAPIKeyID)
	if err != nil {
		return err
	}
	// A running flush may still be renewing the reservation, so it is released
	// only after the flush is done.
	defer func() {
		s.liveness.quiesce()
		releaseWorkerConnection()
	}()
	releasePending = nil

	// The row is written before anything else is done for this worker id: a
	// refusal means the id belongs to a live worker of another environment, or to
	// one whose open tasks are in another environment.
	if err := s.dbUpsertWorker(ctx, registered.worker); err != nil {
		s.registry.Deregister(reg.GetWorkerId(), registered.worker.regToken)
		return status.Errorf(codes.AlreadyExists, "register worker: %v", store.ErrWorkerIDInUse)
	}
	recordWorkerStreamsOpen(ctx, reg.GetQueues(), 1)

	// Reconcile in-flight tasks from the registration (reconnect recovery).
	// Passing workerID enables the adversarial ownership check.
	if err := s.reconcileInFlightTasks(ctx, reg.GetWorkerId(), projectID, reg.GetInFlightTasks()); err != nil {
		recordWorkerStreamsOpen(ctx, reg.GetQueues(), -1)
		recordWorkerStreamDisconnect(ctx, streamDisconnectReason(err))
		s.releaseLostStream(projectID, registered.worker)
		return err
	}

	// Emit audit event.
	s.emitWorkerAudit(ctx, domain.AuditActionWorkerConnected, projectID, reg.GetWorkerId(), map[string]any{
		fieldWorkerID: reg.GetWorkerId(),
		"hostname":    reg.GetHostname(),
		"queues":      reg.GetQueues(),
	})

	slog.Info("grpc worker registered",
		fieldWorkerID, reg.GetWorkerId(),
		fieldProjectID, projectID,
		"hostname", reg.GetHostname(),
		"queues", reg.GetQueues(),
		"slots_total", reg.GetSlotsTotal(),
	)

	sendWorkerRegistrationAck(stream, reg.GetWorkerId())

	// Clean up on any exit path. Pass the per-registration token so a stale
	// goroutine cannot evict a live replacement that registered under the
	// same WorkerID after a reconnect race.
	myToken := registered.worker.regToken
	var streamEndErr error
	defer func() {
		recordWorkerStreamsOpen(context.Background(), reg.GetQueues(), -1)
		recordWorkerStreamDisconnect(context.Background(), streamDisconnectReason(streamEndErr))
		s.cleanupRegistration(projectID, reg.GetWorkerId(), myToken)
	}()

	handlerGate := &streamHandlerGate{}
	firstErr := s.runWorkerStreamLoops(workerStreamLoopConfig{
		handlerGate:                 handlerGate,
		ctx:                         ctx,
		stream:                      stream,
		registered:                  registered,
		registration:                reg,
		projectID:                   projectID,
		apiKeyID:                    apiKey.ID,
		apiKeyExpiresAt:             apiKeyExpiresAt,
		apiKeyHasExpiry:             apiKeyHasExpiry,
		revokeKeySub:                revokeKeySub,
		expireKeySub:                expireKeySub,
		closeRevokeSubOnEarlyReturn: &closeRevokeSubOnEarlyReturn,
		closeExpireSubOnEarlyReturn: &closeExpireSubOnEarlyReturn,
	})
	streamEndErr = firstErr
	// A result the worker sent just before it closed the stream is still being
	// recorded by its handler; let it commit before cleanup requeues open tasks.
	handlerGate.closeAndWait()
	if handlerGate.resultUnstored() {
		s.releaseLostStream(projectID, registered.worker)
		return firstErr
	}
	s.cleanupRegistration(projectID, reg.GetWorkerId(), myToken)
	return firstErr
}

func (s *workerService) ensureAPIKeyControlSubscriptions(
	ctx context.Context,
	apiKeyID string,
	revokeSub *pubsub.Subscription,
	expireSub *pubsub.Subscription,
) (revoke, expire *pubsub.Subscription, err error) {
	// The API key context is refreshed after the registration receive, so this
	// helper is safe to call both before and after the first worker message.
	if apiKeyID == "" {
		return revokeSub, expireSub, nil
	}
	if revokeSub == nil {
		revokeChannel := apiKeyRevokedChannel(apiKeyID)
		sub, err := subscribeRequiredWorkerControlChannel(ctx, s.pub, revokeChannel, "api key revocation")
		if err != nil {
			return nil, expireSub, err
		}
		revokeSub = sub
	}
	if expireSub == nil {
		expireChannel := apiKeyExpiresChannel(apiKeyID)
		sub, err := subscribeRequiredWorkerControlChannel(ctx, s.pub, expireChannel, "api key expiry")
		if err != nil {
			return revokeSub, nil, err
		}
		expireSub = sub
	}
	return revokeSub, expireSub, nil
}

type workerStreamLoopConfig struct {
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

type workerAckQueries interface {
	AcknowledgeWorkerTask(ctx context.Context, scope store.ProjectScope, workerID, runID string) error
}

func (s *workerService) runWorkerStreamLoops(cfg workerStreamLoopConfig) error {
	reg := cfg.registration
	disconnectSub := s.subscribeWorkerDisconnect(cfg.ctx, cfg.projectID, reg.GetWorkerId())

	// The listeners end with listenCtx, so they are waited for here. The send
	// and receive loops block on the transport, which only the return of the
	// handler ends, so waiting for them here could not return.
	listenCtx, stopListeners := context.WithCancel(cfg.ctx)
	var listeners, transport conc.WaitGroup
	defer listeners.Wait()
	defer stopListeners()
	// One extra slot: the send stall watchdog reports from a timer callback in
	// addition to the loop goroutines, and no sender may ever block.
	streamErr := make(chan error, workerStreamGoroutineCount(
		disconnectSub,
		cfg.revokeKeySub,
		cfg.apiKeyHasExpiry || cfg.expireKeySub != nil,
	)+1+maxExtraResultWrites)

	if disconnectSub != nil {
		listenForWorkerForceDisconnect(listenCtx, &listeners, streamErr, disconnectSub, reg.GetWorkerId(), cfg.projectID)
	}
	if cfg.revokeKeySub != nil {
		*cfg.closeRevokeSubOnEarlyReturn = false
		s.listenForAPIKeyRevocation(listenCtx, &listeners, streamErr, cfg.revokeKeySub, cfg.registered.worker, cfg.apiKeyID, reg.GetWorkerId(), cfg.projectID)
	}
	if cfg.apiKeyHasExpiry || cfg.expireKeySub != nil {
		*cfg.closeExpireSubOnEarlyReturn = false
		s.listenForAPIKeyExpiry(listenCtx, &listeners, streamErr, cfg.apiKeyExpiresAt, cfg.apiKeyHasExpiry, cfg.expireKeySub, cfg.registered.worker, cfg.apiKeyID, reg.GetWorkerId(), cfg.projectID)
	}
	cw := cfg.registered.worker
	startWorkerSendLoop(cfg.ctx, &transport, streamErr, cfg.registered.sendCh, cfg.stream,
		withSendAbort(cw.abortCh, cw.abortReason),
		withSendHandoff(cw.handoff),
	)
	s.startWorkerRecvLoop(
		cfg.ctx,
		cfg.handlerGate,
		&transport,
		streamErr,
		cfg.stream,
		reg.GetWorkerId(),
		cfg.projectID,
		withStreamGuard(newWorkerStreamGuardForWorker(cw)),
	)
	firstErr := <-streamErr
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

// workerStreamEndedByTransport reports whether the stream ended because the
// worker or the connection went away, as opposed to the server closing it on
// purpose. Server-initiated ends leave the receive loop blocked on a live
// stream until the handler returns, so waiting for it would only delay cleanup.
func workerStreamEndedByTransport(ctx context.Context, err error) bool {
	switch {
	case errors.Is(err, errForceDisconnected),
		errors.Is(err, errAPIKeyRevoked),
		errors.Is(err, errAPIKeyExpired),
		errors.Is(err, errWorkerConnectionRenewalFailed):
		return false
	}
	// A typed close (stalled reader, silent stream, undeliverable cancel,
	// malformed messages) is the gateway closing the stream on purpose.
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

type registeredWorkerStream struct {
	worker *ConnectedWorker
	sendCh chan *workerv1.ServerMessage
}

func (s *workerService) registerWorkerStream(
	ctx context.Context,
	apiKey *domain.APIKey,
	projectID string,
	reg *workerv1.WorkerRegistration,
	pendingProjectID string,
	pendingAPIKeyID string,
) (registeredWorkerStream, func(), error) {
	workerConnectionReservationID, releaseWorkerConnection, err := s.reserveWorkerConnection(ctx, projectID)
	if err != nil {
		return registeredWorkerStream{}, nil, err
	}

	sendCh := make(chan *workerv1.ServerMessage, 32)
	cw := newConnectedWorkerFromRegistration(reg, apiKey, projectID, sendCh)
	cw.live = newStreamLiveness(workerConnectionReservationID, cw.Status, time.Now())
	s.registry.ReleasePendingStream(pendingProjectID, pendingAPIKeyID)
	if err := s.registry.Register(cw); err != nil {
		releaseWorkerConnection()
		if errors.Is(err, ErrWorkerStreamQuotaExceeded) {
			return registeredWorkerStream{}, nil, status.Errorf(codes.ResourceExhausted, "register worker: %v", err)
		}
		return registeredWorkerStream{}, nil, status.Errorf(codes.AlreadyExists, "register worker: %v", err)
	}

	return registeredWorkerStream{worker: cw, sendCh: sendCh}, releaseWorkerConnection, nil
}

func workerRegistrationFromFirstMessage(msg *workerv1.WorkerMessage) (*workerv1.WorkerRegistration, error) {
	if msg == nil {
		return nil, status.Error(codes.InvalidArgument, "first message must be WorkerRegistration")
	}
	regPayload, ok := msg.GetPayload().(*workerv1.WorkerMessage_Registration)
	if !ok || regPayload.Registration == nil {
		return nil, status.Error(codes.InvalidArgument, "first message must be WorkerRegistration")
	}
	return regPayload.Registration, nil
}

func (s *workerService) apiKeyLookupResolver() apiKeyResolver {
	if s == nil {
		return nil
	}
	if s.apiKeyResolver != nil {
		return s.apiKeyResolver
	}
	return queryAPIKeyResolver(s.queries)
}

func workerStreamGoroutineCount(disconnectSub, revokeKeySub *pubsub.Subscription, hasExpiry bool) int {
	goroutineCount := 2
	if disconnectSub != nil {
		goroutineCount++
	}
	if revokeKeySub != nil {
		goroutineCount++
	}
	if hasExpiry {
		goroutineCount++
	}
	return goroutineCount
}

func sendWorkerRegistrationAck(stream workerv1.WorkerService_StreamTasksServer, workerID string) {
	_ = stream.Send(&workerv1.ServerMessage{
		Payload: &workerv1.ServerMessage_Ack{
			Ack: &workerv1.Acknowledged{Id: workerID},
		},
	})
}

func newConnectedWorkerFromRegistration(
	reg *workerv1.WorkerRegistration,
	apiKey *domain.APIKey,
	projectID string,
	sendCh chan *workerv1.ServerMessage,
) *ConnectedWorker {
	return &ConnectedWorker{
		WorkerID:       reg.GetWorkerId(),
		ProjectID:      projectID,
		EnvironmentID:  apiKey.EnvironmentID,
		APIKeyID:       apiKey.ID,
		Name:           reg.GetName(),
		Hostname:       reg.GetHostname(),
		SDKVersion:     reg.GetSdkVersion(),
		SDKLanguage:    reg.GetSdkLanguage(),
		Queues:         reg.GetQueues(),
		SlotsTotal:     reg.GetSlotsTotal(),
		SlotsAvailable: reg.GetSlotsAvailable(),
		Status:         wordActive,
		SendCh:         sendCh,
		revokeCh:       make(chan struct{}),
		abortCh:        make(chan struct{}),
		handoff:        newStreamHandoff(),
	}
}

// sendLoopOption tunes startWorkerSendLoop.
type sendLoopOption func(*sendLoopConfig)

type sendLoopConfig struct {
	stallTimeout time.Duration
	abort        <-chan struct{}
	abortErr     func() error
	handoff      *streamHandoff
}

// withSendHandoff records each assignment before it is sent, and drops the ones
// a replaced stream may no longer send.
func withSendHandoff(handoff *streamHandoff) sendLoopOption {
	return func(c *sendLoopConfig) { c.handoff = handoff }
}

// withSendAbort closes the send loop with abortErr() when abort is closed.
func withSendAbort(abort <-chan struct{}, abortErr func() error) sendLoopOption {
	return func(c *sendLoopConfig) {
		c.abort = abort
		c.abortErr = abortErr
	}
}

// withSendStallTimeout overrides how long a worker may stop reading while its
// send buffer is full before the stream is closed.
func withSendStallTimeout(d time.Duration) sendLoopOption {
	return func(c *sendLoopConfig) { c.stallTimeout = d }
}

// startWorkerSendLoop forwards queued server messages to the worker. A worker
// that stops reading blocks stream.Send; once that has lasted the stall
// timeout with the send buffer full, the stream is closed so a stuck worker
// cannot hold dispatchers and credits forever.
//
//nolint:gocognit // The claim of an assignment and its send stay in one loop.
func startWorkerSendLoop(
	ctx context.Context,
	wg *conc.WaitGroup,
	streamErr chan<- error,
	sendCh <-chan *workerv1.ServerMessage,
	stream workerv1.WorkerService_StreamTasksServer,
	opts ...sendLoopOption,
) {
	cfg := sendLoopConfig{stallTimeout: workerSendStallTimeout}
	for _, opt := range opts {
		opt(&cfg)
	}
	var watch *sendStallWatch
	if cfg.stallTimeout > 0 {
		watch = newSendStallWatch(cfg.stallTimeout, sendCh, streamErr)
	}
	goStreamLoop(wg, "send", reportStreamEnd(streamErr), func() {
		defer watch.disarm()
		for {
			select {
			case <-ctx.Done():
				streamErr <- nil
				return
			case <-cfg.abort:
				streamErr <- cfg.abortErr()
				return
			case msg, open := <-sendCh:
				if !open {
					streamErr <- nil
					return
				}
				if !cfg.handoff.claim(msg) {
					continue
				}
				watch.arm()
				err := stream.Send(msg)
				watch.disarm()
				if err != nil {
					streamErr <- fmt.Errorf("send: %w", err)
					return
				}
			}
		}
	})
}

// sendStallWatch reports errWorkerSendStalled when one Send stays blocked for
// the stall timeout while the send buffer is full. Ending the stream then
// cancels its context, which unblocks the Send.
type sendStallWatch struct {
	mu      sync.Mutex
	timer   *time.Timer
	armed   bool
	stall   time.Duration
	recheck time.Duration
}

func newSendStallWatch(stall time.Duration, sendCh <-chan *workerv1.ServerMessage, streamErr chan<- error) *sendStallWatch {
	w := &sendStallWatch{stall: stall, recheck: max(stall/10, time.Millisecond)}
	// The callback only runs after arm, which happens after w.timer is set.
	w.timer = time.AfterFunc(time.Hour, func() {
		w.mu.Lock()
		defer w.mu.Unlock()
		if !w.armed {
			return
		}
		if len(sendCh) < cap(sendCh) {
			w.timer.Reset(w.recheck)
			return
		}
		select {
		case streamErr <- errWorkerSendStalled:
		default:
		}
	})
	w.timer.Stop()
	return w
}

func (w *sendStallWatch) arm() {
	if w == nil {
		return
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	w.armed = true
	w.timer.Reset(w.stall)
}

func (w *sendStallWatch) disarm() {
	if w == nil {
		return
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	w.armed = false
	w.timer.Stop()
}

// recvLoopOption tunes startWorkerRecvLoop.
type recvLoopOption func(*workerStreamGuard) *workerStreamGuard

// withStreamGuard replaces the default per-stream guard.
func withStreamGuard(g *workerStreamGuard) recvLoopOption {
	return func(*workerStreamGuard) *workerStreamGuard { return g }
}

//nolint:gocognit // Stream guard and message handling of the durability path stay together.
func (s *workerService) startWorkerRecvLoop(
	ctx context.Context,
	gate *streamHandlerGate,
	wg *conc.WaitGroup,
	streamErr chan<- error,
	stream workerv1.WorkerService_StreamTasksServer,
	workerID string,
	projectID string,
	opts ...recvLoopOption,
) {
	guard := newWorkerStreamGuard(nil)
	for _, opt := range opts {
		guard = opt(guard)
	}
	var results storingResults
	goStreamLoop(wg, "receive", reportStreamEnd(streamErr), func() {
		defer gate.markRecvDone()
		for {
			msg, err := stream.Recv()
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
			// What a worker sends for one run is handled in the order it was sent.
			results.wait(runIDOf(msg))
			if !gate.enter() {
				return
			}
			handleNext := func() (stored bool) {
				defer gate.leave()
				return s.handleStreamMessage(ctx, gate, workerID, projectID, msg)
			}
			if msg.GetTaskResult() != nil && s.takeResultWrite() {
				stored := results.begin(runIDOf(msg))
				goStreamLoop(wg, "result", reportStreamEnd(streamErr), func() {
					defer s.endResultWrite()
					defer stored()
					if !handleNext() {
						reportStreamEnd(streamErr)(errTaskResultNotStored)
					}
				})
				continue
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
	ctx context.Context, gate *streamHandlerGate, workerID, projectID string, msg *workerv1.WorkerMessage,
) bool {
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

func listenForWorkerForceDisconnect(
	ctx context.Context,
	wg *conc.WaitGroup,
	streamErr chan<- error,
	disconnectSub *pubsub.Subscription,
	workerID string,
	projectID string,
) {
	goStreamLoop(wg, "force disconnect listener", reportStreamEnd(streamErr), func() {
		defer disconnectSub.Close()
		signalCh := disconnectSub.Ch
		for {
			select {
			case <-ctx.Done():
				streamErr <- nil
				return
			case _, ok := <-signalCh:
				// A subscription that ended says nothing about the worker.
				if !ok {
					signalCh = nil
					continue
				}
				slog.Info("grpc worker force-disconnect received",
					fieldWorkerID, workerID,
					fieldProjectID, projectID,
				)
				streamErr <- errForceDisconnected
				return
			}
		}
	})
}

func (s *workerService) listenForAPIKeyRevocation(
	ctx context.Context,
	wg *conc.WaitGroup,
	streamErr chan<- error,
	revokeKeySub *pubsub.Subscription,
	cw *ConnectedWorker,
	apiKeyID string,
	workerID string,
	projectID string,
) {
	goStreamLoop(wg, "api key revocation listener", reportStreamEnd(streamErr), func() {
		defer revokeKeySub.Close()
		signalCh := revokeKeySub.Ch
		for {
			select {
			case <-ctx.Done():
				streamErr <- nil
				return
			case _, ok := <-signalCh:
				// Only a delivered message revokes. A subscription that ended
				// says nothing about the key.
				if !ok {
					signalCh = nil
					continue
				}
				slog.Info("grpc worker api key revoked, closing stream",
					fieldWorkerID, workerID,
					"api_key_id", apiKeyID,
					fieldProjectID, projectID,
				)
				// Also close via registry so co-located streams for the same key are notified.
				s.registry.CloseByAPIKey(apiKeyID)
				streamErr <- errAPIKeyRevoked
				return
			case <-cw.revokeCh:
				// Triggered locally by registry.CloseByAPIKey from another goroutine.
				slog.Info("grpc worker api key revoked (local signal), closing stream",
					fieldWorkerID, workerID,
					"api_key_id", apiKeyID,
				)
				streamErr <- errAPIKeyRevoked
				return
			}
		}
	})
}

//nolint:gocognit,gocyclo,maintidx,cyclop // Closes the streams of an expired key; the auth cases stay together.
func (s *workerService) listenForAPIKeyExpiry(
	ctx context.Context,
	wg *conc.WaitGroup,
	streamErr chan<- error,
	expiresAt time.Time,
	hasExpiry bool,
	expireKeySub *pubsub.Subscription,
	_ *ConnectedWorker,
	apiKeyID string,
	workerID string,
	projectID string,
) {
	goStreamLoop(wg, "api key expiry listener", reportStreamEnd(streamErr), func() {
		var timer *time.Timer
		var timerCh <-chan time.Time
		resetTimer := func(deadline time.Time) bool {
			wait := time.Until(deadline)
			if wait <= 0 {
				return false
			}
			if timer == nil {
				timer = time.NewTimer(wait)
			} else {
				if !timer.Stop() {
					select {
					case <-timer.C:
					default:
					}
				}
				timer.Reset(wait)
			}
			timerCh = timer.C
			return true
		}
		if hasExpiry && !resetTimer(expiresAt) {
			streamErr <- errAPIKeyExpired
			s.registry.CloseByAPIKey(apiKeyID)
			return
		}
		defer func() {
			if timer != nil {
				timer.Stop()
			}
			if expireKeySub != nil {
				expireKeySub.Close()
			}
		}()
		var expireSignalCh <-chan []byte
		var reconnected, overflowed <-chan struct{}
		if expireKeySub != nil {
			expireSignalCh = expireKeySub.Ch
			reconnected, overflowed = expireKeySub.Reconnected(), expireKeySub.Overflowed()
		}
		// The revocation and expiry channels share a connection, so one re-read
		// here covers both after messages may have been lost.
		var recheck apiKeyRecheck
		for {
			select {
			case <-ctx.Done():
				streamErr <- nil
				return
			case payload, ok := <-expireSignalCh:
				if !ok {
					expireSignalCh = nil
					continue
				}
				nextExpiry, err := parseAPIKeyExpirySignal(payload)
				if err != nil {
					slog.Warn("grpc worker api key expiry signal invalid, closing stream",
						fieldWorkerID, workerID,
						"api_key_id", apiKeyID,
						fieldProjectID, projectID,
						fieldError, err,
					)
					s.registry.CloseByAPIKey(apiKeyID)
					streamErr <- errAPIKeyExpired
					return
				}
				if !resetTimer(nextExpiry) {
					streamErr <- errAPIKeyExpired
					s.registry.CloseByAPIKey(apiKeyID)
					return
				}
			case <-reconnected:
				recheck.schedule()
			case <-overflowed:
				recheck.schedule()
			case <-recheck.due:
				key, err := s.checkAPIKey(ctx, projectID, apiKeyID)
				switch {
				case errors.Is(err, errAPIKeyRevoked), errors.Is(err, errAPIKeyExpired):
					slog.InfoContext(ctx, "grpc worker api key no longer valid after a control channel gap, closing stream",
						fieldWorkerID, workerID,
						"api_key_id", apiKeyID,
						fieldProjectID, projectID,
						"reason", err,
					)
					s.registry.CloseByAPIKey(apiKeyID)
					streamErr <- err
					return
				case err != nil:
					slog.DebugContext(ctx, "grpc worker api key re-read failed, keeping stream",
						fieldWorkerID, workerID,
						"api_key_id", apiKeyID,
						fieldError, err,
					)
					recheck.retry()
				default:
					recheck = apiKeyRecheck{}
					if next, ok := workerAPIKeyExpiresAt(key); ok && !resetTimer(next) {
						s.registry.CloseByAPIKey(apiKeyID)
						streamErr <- errAPIKeyExpired
						return
					}
				}
			case <-timerCh:
				slog.Info("grpc worker api key rotation grace expired, closing stream",
					fieldWorkerID, workerID,
					"api_key_id", apiKeyID,
					fieldProjectID, projectID,
				)
				streamErr <- errAPIKeyExpired
				s.registry.CloseByAPIKey(apiKeyID)
				return
			}
		}
	})
}

func parseAPIKeyExpirySignal(payload []byte) (time.Time, error) {
	deadline, err := time.Parse(time.RFC3339Nano, strings.TrimSpace(string(payload)))
	if err != nil {
		return time.Time{}, fmt.Errorf("parse api key expiry signal: %w", err)
	}
	return deadline, nil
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
	case errors.Is(err, errForceDisconnected):
		return "forced"
	case errors.Is(err, errAPIKeyRevoked):
		return "revoked"
	case errors.Is(err, errAPIKeyExpired):
		return "expired"
	case errors.Is(err, errWorkerConnectionRenewalFailed):
		return "worker_connection_reservation_lost"
	default:
		return fieldError
	}
}

// reserveWorkerConnection asks the ConnectionLimit for a slot and returns the
// reservation ID and the release function. With no ConnectionLimit it returns
// an empty reservation ID and a no-op release, so the stream is admitted.
func (s *workerService) reserveWorkerConnection(ctx context.Context, projectID string) (id string, done func(), err error) {
	if s.connectionLimit == nil {
		return "", func() {}, nil
	}
	reservationID := uuid.Must(uuid.NewV7()).String()
	release, err := s.connectionLimit.ReserveConnection(ctx, projectID, reservationID, s.workerConnectionLease())
	if err != nil {
		return "", func() {}, status.Errorf(codes.ResourceExhausted, "%v", err)
	}
	if release == nil {
		release = func() {}
	}
	return reservationID, release, nil
}

// defaultWorkerConnectionLease is the lease with no heartbeat timeout set.
const defaultWorkerConnectionLease = 90 * time.Second

func (s *workerService) workerConnectionLease() time.Duration {
	if s.cfg != nil && s.cfg.WorkerHeartbeatTimeout > 0 {
		return s.cfg.WorkerHeartbeatTimeout * 3
	}
	return defaultWorkerConnectionLease
}

func (s *workerService) reservePendingWorkerStream(projectID, apiKeyID string) (func(), error) {
	if err := s.registry.ReservePendingStream(projectID, apiKeyID); err != nil {
		if errors.Is(err, ErrWorkerStreamQuotaExceeded) {
			return nil, status.Errorf(codes.ResourceExhausted, "reserve worker stream: %v", err)
		}
		return nil, status.Errorf(codes.Internal, "reserve worker stream: %v", err)
	}

	return func() {
		s.registry.ReleasePendingStream(projectID, apiKeyID)
	}, nil
}

//nolint:gocyclo,maintidx,cyclop // Key revocation and expiry must end the wait for registration; the cases stay together.
func recvWorkerRegistrationMessage(
	ctx context.Context,
	stream workerv1.WorkerService_StreamTasksServer,
	revokeKeySub *pubsub.Subscription,
	apiKeyID string,
	apiKeyExpiresAt time.Time,
	apiKeyHasExpiry bool,
) (*workerv1.WorkerMessage, error) {
	if revokeKeySub == nil && !apiKeyHasExpiry {
		return stream.Recv()
	}
	if apiKeyHasExpiry && !apiKeyExpiresAt.After(time.Now()) {
		return nil, errAPIKeyExpired
	}

	var expiryCh <-chan time.Time
	var expiryTimer *time.Timer
	if apiKeyHasExpiry {
		expiryTimer = time.NewTimer(time.Until(apiKeyExpiresAt))
		expiryCh = expiryTimer.C
		defer expiryTimer.Stop()
	}
	var revokeCh <-chan []byte
	if revokeKeySub != nil {
		revokeCh = revokeKeySub.Ch
	}

	type recvResult struct {
		msg *workerv1.WorkerMessage
		err error
	}
	recvCh := make(chan recvResult, 1)
	var recvWG conc.WaitGroup
	// A Recv still blocked when this returns is ended by the return of the
	// handler, so only one that delivered is waited for.
	goStreamLoop(&recvWG, "registration receive", func(err error) { recvCh <- recvResult{err: err} }, func() {
		msg, err := stream.Recv()
		recvCh <- recvResult{msg: msg, err: err}
	})

	for {
		select {
		case res := <-recvCh:
			recvWG.Wait()
			return res.msg, res.err
		case _, ok := <-revokeCh:
			if !ok {
				revokeCh = nil
				continue
			}
			slog.Info("grpc worker api key revoked before registration", "api_key_id", apiKeyID)
			return nil, errAPIKeyRevoked
		case <-expiryCh:
			slog.Info("grpc worker api key expired before registration", "api_key_id", apiKeyID)
			return nil, errAPIKeyExpired
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
}

// cleanupRegistration performs stream-exit cleanup only for the connection
// that still owns the live registry entry. Stale streams from same-ID
// reconnect races must not mark a replacement worker offline or requeue its
// assignments.
func (s *workerService) cleanupRegistration(projectID, workerID string, token uint64) {
	if s.registry.Deregister(workerID, token) {
		// A flush that read the stream before it was deregistered would mark
		// the worker active again if it wrote after the offline write.
		s.liveness.quiesce()
		s.finalizeDisconnect(projectID, workerID)
	}
}

// releaseLostStream is cleanupRegistration for a stream whose worker still has
// a result to report. Requeueing its open tasks would refuse that result and run
// finished work again, so they stay open: the worker's reconnect settles them,
// and a dispatch that is not answered in time requeues its own.
func (s *workerService) releaseLostStream(projectID string, worker *ConnectedWorker) {
	if s.registry.Deregister(worker.WorkerID, worker.regToken) {
		s.liveness.quiesce()
		worker.handoff.lose()
		s.recordDisconnect(projectID, worker.WorkerID)
	}
}

// workerRecvDrainTimeout bounds how long cleanup waits for the receive loop to
// read the messages a closed stream still holds. A closed transport returns
// them and then an error within milliseconds; the bound only guards against a
// receive loop that does not return.
const workerRecvDrainTimeout = 2 * time.Second

const (
	// taskResultWriteTimeout bounds one try to store a received task result.
	taskResultWriteTimeout = 10 * time.Second
	// defaultResultRetryWindow is how long after the first try another may still
	// start. The stream reads nothing else meanwhile, so the window and one last
	// try together stay under the heartbeat timeout, which ends a silent stream.
	defaultResultRetryWindow = 15 * time.Second
	firstResultRetryWait     = 100 * time.Millisecond
	maxResultRetryWait       = 2 * time.Second
)

// resultRetryUntil returns the time after which no new try to store a result starts.
func (s *workerService) resultRetryUntil() time.Time {
	if s.resultRetryWindow > 0 {
		return time.Now().Add(s.resultRetryWindow)
	}
	return time.Now().Add(defaultResultRetryWindow)
}

// retryResultWrite calls write until it succeeds, until has passed or ctx ends.
// A value the database refuses is not tried again: it would be refused each time.
func retryResultWrite(ctx context.Context, until time.Time, write func(context.Context) error) error {
	for wait := firstResultRetryWait; ; wait = min(wait*2, maxResultRetryWait) {
		err := tryResultWrite(ctx, write)
		if err == nil || resultRefused(err) || time.Now().Add(wait).After(until) {
			return err
		}
		timer := time.NewTimer(wait)
		select {
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
			return err
		}
	}
}

// storeResultOrFail is retryResultWrite for a result whose value the database may
// refuse, such as a text with a NUL character. It would be refused each time, and
// the run would wait for its timeout, so fail then makes the result a failure
// with a text the database takes, and that is stored instead.
func storeResultOrFail(
	ctx context.Context, until time.Time, workerID, runID string, write func(context.Context) error, fail func(),
) error {
	err := retryResultWrite(ctx, until, write)
	if !resultRefused(err) {
		return err
	}
	slog.Warn("grpc worker result: the database refuses its value - treating as failure",
		fieldWorkerID, workerID, "run_id", runID, fieldError, err)
	fail()
	return retryResultWrite(ctx, until, write)
}

func tryResultWrite(ctx context.Context, write func(context.Context) error) error {
	ctx, cancel := context.WithTimeout(ctx, taskResultWriteTimeout)
	defer cancel()
	return write(ctx)
}

// resultRefused reports whether the database refused a value of the result.
func resultRefused(err error) bool {
	_, _, refused := store.RefusalOf(err)
	return refused
}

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
		return s.handleAck(ctx, workerID, projectID, p.Ack)
	case *workerv1.WorkerMessage_Registration:
		// Re-registration on an established stream is ignored (handled at connect).
		return nil
	default:
		return nil
	}
}

func (s *workerService) handleAck(ctx context.Context, workerID, projectID string, ack *workerv1.Acknowledged) error {
	return handleWorkerAck(ctx, s.queries, workerID, projectID, ack)
}

func handleWorkerAck(ctx context.Context, q workerAckQueries, workerID, projectID string, ack *workerv1.Acknowledged) error {
	if ack == nil || ack.GetId() == "" {
		return nil
	}
	if len(ack.GetId()) > maxRunIDLen {
		slog.Warn("grpc ack: run_id exceeds bound, rejecting",
			fieldWorkerID, workerID, "run_id_len", len(ack.GetId()))
		return nil
	}
	scope, err := store.NewProjectScope(projectID)
	if err != nil {
		return fmt.Errorf("acknowledge worker task: %w", err)
	}
	return q.AcknowledgeWorkerTask(ctx, scope, workerID, ack.GetId())
}

// handleHeartbeat only notes the time. The liveness flush renews the stream
// lease from it, so a heartbeat costs no round trip. The slot hint in hb is
// informational; the server is authoritative on slot accounting.
func (s *workerService) handleHeartbeat(workerID, projectID string, hb *workerv1.Heartbeat) {
	if hb == nil {
		return
	}
	s.registry.recordHeartbeat(projectID, workerID, time.Now())
}

// handleTaskResult reconciles a completed/failed run from the worker.
// If a WorkerDispatch call is waiting on this run, the result is routed via
// the ResultChannelRegistry so the dispatch goroutine can handle terminal
// state transitions (status update, cost recording). If no channel is
// registered (e.g. the dispatcher timed out), settleUnawaitedResult takes it.
//
// A result the database does not take is tried again for a while. It returns
// errTaskResultNotStored when that did not help, and the stream then closes.
func (s *workerService) handleTaskResult(ctx context.Context, workerID, projectID string, tr *workerv1.TaskResult) error {
	if tr == nil || tr.GetRunId() == "" {
		return nil
	}
	// A worker may close the stream right after it sends a result, which
	// cancels the stream context. The result is already received, so its
	// durable write must not depend on the stream staying open.
	ctx = context.WithoutCancel(ctx)
	// Bound RunId so a malicious worker can't use it as a pubsub-channel
	// amplifier or DB-key blow-up vector.
	if len(tr.GetRunId()) > maxRunIDLen {
		slog.Warn("grpc task result: run_id exceeds bound, rejecting",
			fieldWorkerID, workerID, "run_id_len", len(tr.GetRunId()))
		return nil
	}
	if tr.GetAssignmentId() == "" || tr.GetAttempt() <= 0 {
		slog.Warn("grpc task result: missing assignment identity - rejecting",
			fieldWorkerID, workerID,
			"run_id", tr.GetRunId(),
		)
		return nil
	}
	// The run's last log lines reach subscribers before its result does.
	drainCtx, cancelDrain := context.WithTimeout(ctx, taskResultWriteTimeout)
	s.logs.drain(drainCtx, grpcWorkerLogChannel(tr.GetRunId()))
	cancelDrain()
	// Cap error message so a worker can't bloat DB rows or page logs.
	tr.ErrorMessage = truncateWithMarker(tr.GetErrorMessage(), maxErrorMsgBytes)
	if taskResultOutputInvalid(tr.GetStatus(), tr.GetOutputJson()) {
		slog.Warn("grpc task result: invalid output_json for success result - treating as failure",
			fieldWorkerID, workerID,
			"run_id", tr.GetRunId(),
		)
		tr.Status = wordFailed
		tr.ErrorMessage = invalidWorkerOutputError
		tr.OutputJson = nil
	}

	err := storeResultOrFail(ctx, s.resultRetryUntil(), workerID, tr.GetRunId(), func(ctx context.Context) error {
		return s.storeTaskResult(ctx, workerID, projectID, tr)
	}, func() {
		tr.Status, tr.ErrorMessage, tr.OutputJson = wordFailed, unstorableWorkerResultError, nil
	})
	if err == nil {
		return nil
	}
	slog.Warn("grpc task result: not stored",
		fieldWorkerID, workerID,
		"run_id", tr.GetRunId(),
		"refused", resultRefused(err),
		fieldError, err,
	)
	if resultRefused(err) {
		return nil
	}
	return errTaskResultNotStored
}

// storeTaskResult makes one try at storing a result. An error means the result
// is not stored and another try may store it; a result the worker may not give
// is dropped without one. Every try checks the project, the assignment and the
// attempt again, and the run's handoff lock is held only for the try.
func (s *workerService) storeTaskResult(ctx context.Context, workerID, projectID string, tr *workerv1.TaskResult) error {
	// Route result to a waiting WorkerDispatch call if one exists.
	// The dispatch goroutine is responsible for slot accounting in that path.
	// The result channel is project-scoped so a worker authenticated to a
	// different project cannot deliver a forged TaskResult into another
	// project's dispatch goroutine: Send drops the message on project mismatch.
	if sent, err := s.handOffResult(ctx, workerID, projectID, tr); err != nil || sent {
		// Successfully delivered to the waiting dispatcher - it owns the rest.
		return err
	}

	// No dispatcher is waiting (e.g. timed out or disconnected mid-flight)
	// OR the message was dropped above due to a project mismatch.
	// Adversarial guard: the run is read and written inside the worker's own
	// project. Without it, a worker authenticated to project A could mark runs
	// in project B if it knew (or guessed) the run ID. A run of another project
	// is not found, the same as an id with no row.
	scope, scopeErr := store.NewProjectScope(projectID)
	if scopeErr != nil {
		slog.Warn("grpc task result: worker has no project scope",
			fieldWorkerID, workerID, "run_id", tr.GetRunId(), fieldError, scopeErr)
		return nil
	}
	run, err := s.queries.GetRunScoped(ctx, scope, tr.GetRunId())
	if err != nil && !errors.Is(err, store.ErrRunNotFound) {
		return fmt.Errorf("load run: %w", err)
	}
	if err != nil || run == nil {
		slog.Warn("grpc task result: run not found in the worker's project",
			fieldWorkerID, workerID, "run_id", tr.GetRunId(), "worker_project", projectID, fieldError, err)
		return nil
	}

	// Ownership guard: confirm the worker_tasks row exists and belongs to this
	// worker. This mirrors handleLogLine so a worker cannot mark runs it was
	// never assigned. The row also gives us the task ID needed to drive the
	// worker_tasks transition below.
	taskRow, taskErr := s.queries.GetOpenWorkerTaskByAssignment(ctx, tr.GetAssignmentId(), workerID, projectID, tr.GetRunId(), int(tr.GetAttempt()))
	if taskErr != nil {
		return fmt.Errorf("ownership lookup: %w", taskErr)
	}
	if taskRow == nil {
		if s.keepAnswerToAbortedTask(ctx, run, workerID, tr) {
			return nil
		}
		slog.Warn("grpc task result fallback: rejecting, run not assigned to this worker",
			fieldWorkerID, workerID, "run_id", tr.GetRunId())
		return nil
	}
	// No slot is credited here: a dispatch that held this run gave the slot back
	// when its wait ended, and one that never ran on this replica took none.
	return s.settleUnawaitedResult(ctx, taskRow, tr.GetStatus(), tr.GetErrorMessage(), copyJSONBytes(tr.GetOutputJson()), tr.GetDurationMs())
}

// handOffResult stores a result with its assignment and gives it to the dispatch
// waiting for it. It reports false when none is.
func (s *workerService) handOffResult(ctx context.Context, workerID, projectID string, tr *workerv1.TaskResult) (bool, error) {
	if s.resultChannels == nil {
		return false, nil
	}
	sent, err := s.resultChannels.SendAfterHandoff(tr.GetRunId(), projectID, workerID, tr, func() (bool, error) {
		return s.queries.MarkWorkerTaskResultReceivedByAssignment(
			ctx,
			tr.GetAssignmentId(),
			workerID,
			projectID,
			tr.GetRunId(),
			int(tr.GetAttempt()),
			tr.GetStatus(),
			tr.GetErrorMessage(),
			copyJSONBytes(tr.GetOutputJson()),
			tr.GetDurationMs(),
		)
	})
	if err != nil {
		return false, fmt.Errorf("result handoff: %w", err)
	}
	if sent {
		s.registry.runsOf(projectID, workerID).closed(tr.GetRunId())
	}
	return sent, nil
}

// settleUnawaitedResult applies a result no dispatch is waiting for. It stores
// the result with its assignment, then has the executor, which owns the run's
// move, finalize it. The sweep finalizes a stored result when the executor fails
// or is not wired yet, which is a moment at startup. So an error means only that
// the result is not stored, and a finalizer is never called twice for one.
func (s *workerService) settleUnawaitedResult(
	ctx context.Context,
	task *domain.WorkerTask,
	resultStatus, errorMessage string,
	output json.RawMessage,
	durationMS int64,
) error {
	stored, err := s.queries.MarkWorkerTaskResultReceivedByAssignment(ctx,
		task.ID, task.WorkerID, task.ProjectID, task.RunID, task.Attempt, resultStatus, errorMessage, output, durationMS)
	if err != nil {
		return err
	}
	s.registry.runsOf(task.ProjectID, task.WorkerID).closed(task.RunID)
	if !stored {
		slog.Warn("grpc task result: its assignment closed before it was stored", "task_id", task.ID, "run_id", task.RunID)
		return nil
	}
	finalizer := s.finalizer()
	if finalizer == nil {
		return nil
	}

	taskStatus, err := finalizer.FinalizeWorkerRunResult(ctx, task.RunID, resultStatus, errorMessage, output)
	if err != nil {
		slog.Warn("grpc task result: finalizer failed; the sweep takes the stored result",
			"task_id", task.ID, "run_id", task.RunID, fieldError, err)
		return nil
	}
	if err := s.queries.UpdateWorkerTaskStatus(ctx, task.ID, taskStatus); err != nil {
		slog.Warn("grpc task result: update worker_task status failed",
			"task_id", task.ID,
			"run_id", task.RunID,
			"status", taskStatus,
			fieldError, err,
		)
	}
	return nil
}

// handleLogLine publishes a worker log line to the per-run pub/sub channel.
//
// Adversarial guard: the worker may only emit logs for runs assigned to it
// via worker_tasks (the same row written by WorkerDispatch). Without this
// check, a worker authenticated to project A could publish forged log lines
// to any run in any project, visible via the SSE log stream.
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
		RunID:   ll.GetRunId(),
		Level:   level,
		Message: msg,
		// timestamp_unix_ms is fully worker-controlled; clamp implausible values
		// (non-positive, far-future, or stale/replayed) to server time so they
		// cannot corrupt downstream ordering.
		Timestamp: sanitizeWorkerLogTimestamp(ll.GetTimestampUnixMs(), time.Now()),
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
// answer is reused for logOwnershipTTL.
func (s *workerService) ownsLogRun(ctx context.Context, workerID, projectID, runID string) bool {
	runs := s.registry.runsOf(projectID, workerID)
	if owned, known := runs.check(runID, time.Now()); known {
		return owned
	}
	taskRow, err := s.queries.GetOpenWorkerTaskByRunID(ctx, workerID, projectID, runID)
	if err != nil {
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

func grpcWorkerLogChannel(runID string) string {
	return "worker:log:" + runID
}

// reconcileInFlightTasks handles runs that the worker was executing at the time
// of (re)connection. It applies the correct terminal transition per status and,
// for failed/abandoned runs, schedules a retry per the job's retry policy
// (mirroring the executor's handleFailure path).
//
// Adversarial guard: before reconciling, the run is validated against
// worker_tasks to confirm it was actually assigned to this worker. Mismatches
// are logged and skipped; this prevents a malicious or buggy worker from
// marking runs it doesn't own.
//
// A result the database does not take is tried again, all of them within one
// window. It returns errTaskResultNotStored when that did not help: the worker
// still holds its results, so refusing the registration makes it report them again.
//
//nolint:gocognit // The ownership checks and recovery of in-flight runs stay together.
func (s *workerService) reconcileInFlightTasks(ctx context.Context, workerID, projectID string, tasks []*workerv1.InFlightTask) error {
	scope, scopeErr := store.NewProjectScope(projectID)
	if scopeErr != nil {
		slog.Warn("grpc reconcile: worker has no project scope - skipping",
			fieldWorkerID, workerID, fieldError, scopeErr)
		return nil
	}
	retryUntil := s.resultRetryUntil()
	for _, t := range tasks {
		if t == nil || t.GetRunId() == "" {
			continue
		}
		if len(t.GetRunId()) > maxRunIDLen {
			slog.Warn("grpc reconcile: run_id exceeds bound, skipping",
				fieldWorkerID, workerID, "run_id_len", len(t.GetRunId()))
			continue
		}
		if t.GetAssignmentId() == "" || t.GetAttempt() <= 0 {
			slog.Warn("grpc reconcile: missing assignment identity - skipping",
				fieldWorkerID, workerID,
				"run_id", t.GetRunId(),
			)
			continue
		}
		t.ErrorMessage = truncateWithMarker(t.GetErrorMessage(), maxErrorMsgBytes)
		if taskResultOutputInvalid(t.GetStatus(), t.GetOutputJson()) {
			slog.Warn("grpc reconcile: invalid output_json for completed task - treating as failure",
				fieldWorkerID, workerID,
				"run_id", t.GetRunId(),
			)
			t.Status = wordFailed
			t.ErrorMessage = invalidWorkerOutputError
			t.OutputJson = nil
		}

		err := storeResultOrFail(ctx, retryUntil, workerID, t.GetRunId(), func(ctx context.Context) error {
			return s.reconcileInFlightTask(ctx, scope, workerID, projectID, t)
		}, func() { failUnstorableTask(t) })
		if err == nil {
			continue
		}
		slog.Warn("grpc reconcile: result not stored",
			fieldWorkerID, workerID,
			"run_id", t.GetRunId(),
			"refused", resultRefused(err),
			fieldError, err,
		)
		if !resultRefused(err) {
			return errTaskResultNotStored
		}
	}
	return nil
}

// failUnstorableTask makes the report of t a failure whose text the database takes.
// An abandoned attempt stays one: it counts differently from a failure.
func failUnstorableTask(t *workerv1.InFlightTask) {
	if t.GetStatus() != workertask.StatusAbandoned {
		t.Status = wordFailed
	}
	t.ErrorMessage, t.OutputJson = unstorableWorkerResultError, nil
}

// reconcileInFlightTask makes one try at settling a task the worker reports. An
// error means its result is not stored and another try may store it.
func (s *workerService) reconcileInFlightTask(ctx context.Context, scope store.ProjectScope, workerID, projectID string, t *workerv1.InFlightTask) error {
	// Adversarial guard: verify ownership via worker_tasks.
	taskRow, err := s.queries.GetOpenWorkerTaskByAssignment(ctx, t.GetAssignmentId(), workerID, projectID, t.GetRunId(), int(t.GetAttempt()))
	if err != nil {
		return fmt.Errorf("ownership lookup: %w", err)
	}
	if taskRow == nil {
		// No matching worker_tasks row: mismatch, reject.
		slog.Warn("grpc reconcile: rejecting in-flight task not owned by this assignment",
			fieldWorkerID, workerID,
			"run_id", t.GetRunId(),
			"assignment_id", t.GetAssignmentId(),
			"attempt", t.GetAttempt(),
		)
		return nil
	}
	// The run must be in the worker's own project: the executor loads it by
	// id alone.
	run, err := s.queries.GetRunScoped(ctx, scope, t.GetRunId())
	if err != nil && !errors.Is(err, store.ErrRunNotFound) {
		return fmt.Errorf("load run: %w", err)
	}
	if err != nil || run == nil {
		slog.Warn("grpc reconcile: run not found in the worker's project",
			fieldWorkerID, workerID, "run_id", t.GetRunId(), "worker_project", projectID, fieldError, err)
		return nil
	}

	result, known := inFlightTaskResult(t)
	if !known {
		slog.Warn("grpc reconcile: unknown in-flight task status",
			fieldWorkerID, workerID,
			"run_id", t.GetRunId(),
			"status", t.GetStatus(),
		)
		return nil
	}

	// A dispatch that outlived the previous stream still waits for the answer.
	if sent, err := s.handOffResult(ctx, workerID, projectID, result); err != nil || sent {
		return err
	}
	return s.settleUnawaitedResult(ctx, taskRow, result.GetStatus(), result.GetErrorMessage(), copyJSONBytes(result.GetOutputJson()), 0)
}

// inFlightTaskResult returns the result an in-flight task reports. It is false
// for a status no worker reports.
func inFlightTaskResult(t *workerv1.InFlightTask) (*workerv1.TaskResult, bool) {
	result := &workerv1.TaskResult{RunId: t.GetRunId(), AssignmentId: t.GetAssignmentId(), Attempt: t.GetAttempt()}
	switch t.GetStatus() {
	case "completed":
		result.Status, result.OutputJson = workertask.StatusSuccess, t.GetOutputJson()
	case wordFailed, workertask.StatusAbandoned:
		result.Status, result.ErrorMessage = t.GetStatus(), t.GetErrorMessage()
	default:
		return nil, false
	}
	return result, true
}

func (s *workerService) finalizer() WorkerRunResultFinalizer {
	if s.runFinalizer == nil {
		return nil
	}
	v := s.runFinalizer.Load()
	if v == nil {
		return nil
	}
	finalizer, _ := v.(WorkerRunResultFinalizer)
	return finalizer
}

func copyJSONBytes(in []byte) json.RawMessage {
	if len(in) == 0 {
		return nil
	}
	out := make([]byte, len(in))
	copy(out, in)
	return json.RawMessage(out)
}

// validateRegistration enforces the resource bounds and slot-count sanity
// checks on an incoming WorkerRegistration. Returning a typed gRPC status
// error (codes.InvalidArgument) lets the stream handler reject malformed
// registrations without doing any state mutation. Extracted as a pure
// function so it is exhaustively unit-testable.
//
// Slot-count checks defend the dispatcher: reserveStreamForQueue ranks
// workers by SlotsAvailable, so a worker advertising an oversized or
// negative slot count could either monopolize dispatch or wedge it. We
// trust the worker to report its own concurrency, but only within bounds
// the server can enforce.
func validateRegistration(reg *workerv1.WorkerRegistration) error {
	if reg == nil {
		return status.Error(codes.InvalidArgument, "registration must not be nil")
	}
	if strings.TrimSpace(reg.GetWorkerId()) == "" {
		return status.Error(codes.InvalidArgument, "worker_id must be non-empty")
	}
	if len(reg.GetWorkerId()) > maxWorkerIDLen {
		return status.Errorf(codes.InvalidArgument, "worker_id exceeds %d bytes", maxWorkerIDLen)
	}
	// The checks run in this order, and the first refusal is the answer.
	for _, check := range []func(*workerv1.WorkerRegistration) error{
		validateRegisteredQueues,
		validateRegisteredJobSlugs,
		validateRegisteredMetadata,
		validateRegisteredLoad,
		validateRegisteredDescription,
	} {
		if err := check(reg); err != nil {
			return err
		}
	}
	return nil
}

func validateRegisteredQueues(reg *workerv1.WorkerRegistration) error {
	if len(reg.GetQueues()) > maxQueuesPerWorker {
		return status.Errorf(codes.InvalidArgument, "too many queues: max %d", maxQueuesPerWorker)
	}
	for _, queue := range reg.GetQueues() {
		if strings.TrimSpace(queue) == "" {
			return status.Error(codes.InvalidArgument, "queue must be non-empty")
		}
		if len(queue) > maxQueueNameBytes {
			return status.Errorf(codes.InvalidArgument, "queue exceeds %d bytes", maxQueueNameBytes)
		}
	}
	return nil
}

func validateRegisteredJobSlugs(reg *workerv1.WorkerRegistration) error {
	if len(reg.GetJobSlugs()) > maxJobSlugsPerWorker {
		return status.Errorf(codes.InvalidArgument, "too many job_slugs: max %d", maxJobSlugsPerWorker)
	}
	for _, slug := range reg.GetJobSlugs() {
		if strings.TrimSpace(slug) == "" {
			return status.Error(codes.InvalidArgument, "job_slug must be non-empty")
		}
		if len(slug) > maxJobSlugBytes {
			return status.Errorf(codes.InvalidArgument, "job_slug exceeds %d bytes", maxJobSlugBytes)
		}
	}
	return nil
}

func validateRegisteredMetadata(reg *workerv1.WorkerRegistration) error {
	if len(reg.GetMetadata()) > maxRegistrationMetadataEntries {
		return status.Errorf(codes.InvalidArgument, "too many metadata entries: max %d", maxRegistrationMetadataEntries)
	}
	for key, value := range reg.GetMetadata() {
		if strings.TrimSpace(key) == "" {
			return status.Error(codes.InvalidArgument, "metadata key must be non-empty")
		}
		if len(key) > maxRegistrationMetadataKeyBytes {
			return status.Errorf(codes.InvalidArgument, "metadata key exceeds %d bytes", maxRegistrationMetadataKeyBytes)
		}
		if len(value) > maxRegistrationMetadataValueBytes {
			return status.Errorf(codes.InvalidArgument, "metadata value exceeds %d bytes", maxRegistrationMetadataValueBytes)
		}
	}
	return nil
}

func validateRegisteredLoad(reg *workerv1.WorkerRegistration) error {
	if len(reg.GetInFlightTasks()) > maxInFlightTasks {
		return status.Errorf(codes.InvalidArgument, "too many in-flight tasks: max %d", maxInFlightTasks)
	}
	if reg.GetSlotsTotal() < 0 {
		return status.Errorf(codes.InvalidArgument, "slots_total must be non-negative, got %d", reg.GetSlotsTotal())
	}
	if reg.GetSlotsTotal() > maxSlotsPerWorker {
		return status.Errorf(codes.InvalidArgument, "slots_total exceeds %d", maxSlotsPerWorker)
	}
	if reg.GetSlotsAvailable() < 0 {
		return status.Errorf(codes.InvalidArgument, "slots_available must be non-negative, got %d", reg.GetSlotsAvailable())
	}
	if reg.GetSlotsAvailable() > reg.GetSlotsTotal() {
		return status.Errorf(codes.InvalidArgument, "slots_available (%d) exceeds slots_total (%d)", reg.GetSlotsAvailable(), reg.GetSlotsTotal())
	}
	return nil
}

func validateRegisteredDescription(reg *workerv1.WorkerRegistration) error {
	if len(reg.GetHostname()) > maxHostnameBytes {
		return status.Errorf(codes.InvalidArgument, "hostname exceeds %d bytes", maxHostnameBytes)
	}
	if len(reg.GetSdkVersion()) > maxSDKVersionBytes {
		return status.Errorf(codes.InvalidArgument, "sdk_version exceeds %d bytes", maxSDKVersionBytes)
	}
	if len(reg.GetSdkLanguage()) > maxSDKLanguageBytes {
		return status.Errorf(codes.InvalidArgument, "sdk_language exceeds %d bytes", maxSDKLanguageBytes)
	}
	if len(reg.GetName()) > maxNameBytes {
		return status.Errorf(codes.InvalidArgument, "name exceeds %d bytes", maxNameBytes)
	}
	return nil
}

// dbUpsertWorker writes the worker row and its first stream lease at
// registration, without waiting for the next liveness flush. It returns an error
// only for store.ErrWorkerIDInUse; any other failure is logged, and the next
// flush writes the row.
func (s *workerService) dbUpsertWorker(ctx context.Context, cw *ConnectedWorker) error {
	if err := s.queries.RegisterWorker(ctx, workerRow(*cw)); err != nil {
		if errors.Is(err, store.ErrWorkerIDInUse) {
			return err
		}
		slog.Warn("grpc: immediate db upsert on registration failed",
			fieldWorkerID, cw.WorkerID,
			fieldError, err,
		)
		return nil
	}
	if err := s.queries.RenewWorkerStreamLease(ctx, cw.WorkerID, cw.ProjectID, time.Now().Add(s.workerConnectionLease())); err != nil {
		slog.Warn("grpc: initial worker stream lease failed",
			fieldWorkerID, cw.WorkerID,
			fieldProjectID, cw.ProjectID,
			fieldError, err,
		)
	}
	return nil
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
func (s *workerService) finalizeDisconnect(projectID, workerID string) {
	ctx, cancel := context.WithTimeout(store.ProjectScopedContext(context.Background(), projectID), 5*time.Second)
	defer cancel()
	reason := "worker disconnected before reporting result"
	if lost, err := s.queries.RequeueOpenWorkerTasks(ctx, workerID, projectID, reason); err != nil {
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
	s.recordDisconnect(projectID, workerID)
}

// recordDisconnect marks the worker offline and announces that its stream ended.
func (s *workerService) recordDisconnect(projectID, workerID string) {
	ctx, cancel := context.WithTimeout(store.ProjectScopedContext(context.Background(), projectID), 5*time.Second)
	defer cancel()
	if err := s.queries.SetWorkerStatus(ctx, workerID, projectID, domain.WorkerStatusOffline); err != nil {
		slog.Warn("grpc worker disconnect: failed to mark offline",
			fieldWorkerID, workerID, fieldError, err)
	}
	ackChannel := workerDisconnectAckChannel(projectID, workerID)
	if err := s.pub.Publish(ctx, ackChannel, []byte(workerID)); err != nil {
		slog.Warn("grpc worker disconnect: failed to publish ack",
			fieldWorkerID, workerID,
			fieldProjectID, projectID,
			fieldError, err,
		)
	}
	s.emitWorkerAudit(ctx, domain.AuditActionWorkerDisconnected, projectID, workerID, map[string]any{
		fieldWorkerID: workerID,
	})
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
// group with the events other streams submitted at the same time.
func (s *workerService) appendWorkerAudit(ctx context.Context, ev *domain.AuditEvent) error {
	if s.audit != nil {
		return s.audit.submit(ctx, ev)
	}
	return s.queries.AppendAuditEvents(ctx, ev)
}

// emitWorkerAudit writes an audit event for a worker lifecycle transition.
// Failures are logged but do not abort the caller.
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
	if err := s.appendWorkerAudit(ctx, ev); err != nil {
		slog.Warn("grpc audit: create event failed",
			"action", action,
			fieldWorkerID, workerID,
			fieldError, err,
		)
	}
}
