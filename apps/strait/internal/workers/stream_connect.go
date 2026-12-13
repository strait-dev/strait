package workers

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/sourcegraph/conc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"strait/internal/domain"
	"strait/internal/pubsub"
	"strait/internal/store"
	workerv1 "strait/internal/workers/proto/workerv1"
)

func apiKeyRevokedChannel(apiKeyID string) string {
	return "apikey:revoked:" + apiKeyID
}

func apiKeyExpiresChannel(apiKeyID string) string {
	return "apikey:expires:" + apiKeyID
}

func subscribeRequiredWorkerControlChannel(ctx context.Context, pub pubsub.Publisher, channel, purpose string) (*pubsub.Subscription, error) {
	if pub == nil {
		return nil, refusef(workerv1.ErrorCode_ERROR_CODE_UNAVAILABLE, "worker stream %s subscription unavailable", purpose)
	}
	sub, err := pub.Subscribe(ctx, channel)
	if err != nil {
		return nil, refusef(workerv1.ErrorCode_ERROR_CODE_UNAVAILABLE, "worker stream %s subscription failed: %v", purpose, err)
	}
	if sub == nil {
		err = errors.New("nil subscription")
		return nil, refusef(workerv1.ErrorCode_ERROR_CODE_UNAVAILABLE, "worker stream %s subscription failed: %v", purpose, err)
	}
	return sub, nil
}

// StreamTasks is the bidirectional streaming RPC between the server and a worker SDK.
//
// Protocol:
//  1. Client sends WorkerRegistration as first message, with the protocol version it speaks.
//  2. Server registers the worker, answers with Acknowledged and then Connected, which carries
//     the connection token, and begins dispatching TaskAssignment messages.
//  3. Client sends Heartbeat periodically, which renews its stream lease.
//  4. Client sends TaskResult when a run completes or fails.
//  5. Client sends LogLine for in-flight run logs.
//  6. Client sends TokenRefresh before its connection token ends, which re-reads the API key.
//  7. On disconnect: server deregisters the worker and emits an audit event.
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

	firstMsg, err := recvWorkerRegistrationMessage(ctx, stream, revokeKeySub, apiKey.ID, apiKeyExpiresAt, apiKeyHasExpiry, s.firstMessageTimeout())
	if err != nil {
		// A typed close or a transport status, such as ResourceExhausted for an oversize message,
		// is the typed reason the worker can act on; keep it.
		if _, isStatus := status.FromError(err); isStatus && status.Code(err) != codes.OK {
			return err
		}
		return status.Errorf(codes.Internal, "recv registration: %v", err)
	}
	keyCheckedAt := time.Now()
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
	// The version comes first: what another version means by a field is not known.
	upgradeNotice, err := checkProtocolVersion(s.protocolReleases(), reg.GetProtocolVersion())
	if err != nil {
		return err
	}
	if err := validateRegistration(reg); err != nil {
		return err
	}
	token, issued, err := s.newStreamToken(apiKey, reg.GetWorkerId(), keyCheckedAt)
	if err != nil {
		return refusef(workerv1.ErrorCode_ERROR_CODE_UNAVAILABLE, "the server could not issue a connection token")
	}
	configureGRPCSentryWorkerScope(ctx, reg.GetWorkerId(), reg.GetName(), reg.GetHostname(), reg.GetSdkLanguage(), reg.GetSdkVersion())

	registered, releaseWorkerConnection, err := s.registerWorkerStream(ctx, apiKey, projectID, reg, token, pendingProjectID, pendingAPIKeyID)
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
		return refusef(workerv1.ErrorCode_ERROR_CODE_WORKER_ID_IN_USE, "register worker: %v", store.ErrWorkerIDInUse)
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

	// The send loop has not started, so these two come before every assignment.
	sendWorkerRegistrationAck(stream, reg.GetWorkerId())
	s.sendConnected(stream, issued, upgradeNotice)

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

type registeredWorkerStream struct {
	worker *ConnectedWorker
	sendCh chan *workerv1.ServerMessage
}

func (s *workerService) registerWorkerStream(
	ctx context.Context,
	apiKey *domain.APIKey,
	projectID string,
	reg *workerv1.WorkerRegistration,
	token *streamToken,
	pendingProjectID string,
	pendingAPIKeyID string,
) (registeredWorkerStream, func(), error) {
	workerConnectionReservationID, releaseWorkerConnection, err := s.reserveWorkerConnection(ctx, projectID)
	if err != nil {
		return registeredWorkerStream{}, nil, err
	}

	sendCh := make(chan *workerv1.ServerMessage, 32)
	cw := newConnectedWorkerFromRegistration(reg, apiKey, projectID, sendCh)
	cw.token = token
	cw.live = newStreamLiveness(workerConnectionReservationID, cw.Status, time.Now())
	s.registry.ReleasePendingStream(pendingProjectID, pendingAPIKeyID)
	if err := s.registry.Register(cw); err != nil {
		releaseWorkerConnection()
		if errors.Is(err, ErrWorkerStreamQuotaExceeded) {
			return registeredWorkerStream{}, nil, refuseOverQuota("register worker: %v", err)
		}
		return registeredWorkerStream{}, nil, refusef(workerv1.ErrorCode_ERROR_CODE_WORKER_ID_IN_USE, "register worker: %v", err)
	}

	return registeredWorkerStream{worker: cw, sendCh: sendCh}, releaseWorkerConnection, nil
}

func workerRegistrationFromFirstMessage(msg *workerv1.WorkerMessage) (*workerv1.WorkerRegistration, error) {
	if msg == nil {
		return nil, errFirstMessageNotRegistration
	}
	regPayload, ok := msg.GetPayload().(*workerv1.WorkerMessage_Registration)
	if !ok || regPayload.Registration == nil {
		return nil, errFirstMessageNotRegistration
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

func sendWorkerRegistrationAck(stream workerv1.WorkerService_StreamTasksServer, workerID string) {
	_ = stream.Send(&workerv1.ServerMessage{
		Payload: &workerv1.ServerMessage_Ack{
			Ack: &workerv1.Acknowledged{Id: workerID},
		},
	})
}

func (s *workerService) sendConnected(stream workerv1.WorkerService_StreamTasksServer, token *workerv1.ConnectionToken, upgradeNotice string) {
	_ = stream.Send(&workerv1.ServerMessage{Payload: &workerv1.ServerMessage_Connected{Connected: &workerv1.Connected{
		ProtocolVersion: s.protocolReleases().Newest().String(),
		ConnectionToken: token,
		UpgradeNotice:   upgradeNotice,
	}}})
}

func newConnectedWorkerFromRegistration(
	reg *workerv1.WorkerRegistration,
	apiKey *domain.APIKey,
	projectID string,
	sendCh chan *workerv1.ServerMessage,
) *ConnectedWorker {
	return &ConnectedWorker{
		WorkerID:        reg.GetWorkerId(),
		ProjectID:       projectID,
		EnvironmentID:   apiKey.EnvironmentID,
		APIKeyID:        apiKey.ID,
		Name:            reg.GetName(),
		Hostname:        reg.GetHostname(),
		SDKVersion:      reg.GetSdkVersion(),
		SDKLanguage:     reg.GetSdkLanguage(),
		ProtocolVersion: reg.GetProtocolVersion(),
		Queues:          reg.GetQueues(),
		SlotsTotal:      reg.GetSlotsTotal(),
		SlotsAvailable:  reg.GetSlotsAvailable(),
		Status:          wordActive,
		SendCh:          sendCh,
		revokeCh:        make(chan struct{}),
		abortCh:         make(chan struct{}),
		handoff:         newStreamHandoff(),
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
		return "", func() {}, refuseOverQuota("%v", err)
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
			return nil, refuseOverQuota("reserve worker stream: %v", err)
		}
		return nil, status.Errorf(codes.Internal, "reserve worker stream: %v", err)
	}

	return func() {
		s.registry.ReleasePendingStream(projectID, apiKeyID)
	}, nil
}

// defaultRegistrationTimeout is how long a stream may stay open without its first
// message. Until then it holds a place in the stream quota of its key.
const defaultRegistrationTimeout = 10 * time.Second

func (s *workerService) firstMessageTimeout() time.Duration {
	if s.registrationTimeout > 0 {
		return s.registrationTimeout
	}
	return defaultRegistrationTimeout
}

// workerQuotaRetryAfter is when a worker over a stream limit tries again: the slots
// of a process that died come back when their lease ends.
const workerQuotaRetryAfter = 30 * time.Second

func refuseOverQuota(format string, args ...any) error {
	return refuseFor(workerQuotaRetryAfter, workerv1.ErrorCode_ERROR_CODE_QUOTA_EXCEEDED, format, args...)
}

//nolint:maintidx // Key revocation and expiry must end the wait for registration; the cases stay together.
func recvWorkerRegistrationMessage(
	ctx context.Context,
	stream workerv1.WorkerService_StreamTasksServer,
	revokeKeySub *pubsub.Subscription,
	apiKeyID string,
	apiKeyExpiresAt time.Time,
	apiKeyHasExpiry bool,
	timeout time.Duration,
) (*workerv1.WorkerMessage, error) {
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
	idle := time.NewTimer(timeout)
	defer idle.Stop()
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
		case <-idle.C:
			return nil, errRegistrationTimeout
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
}

var errFirstMessageNotRegistration = refuse(&workerv1.ErrorDetail{
	Code: workerv1.ErrorCode_ERROR_CODE_INVALID_MESSAGE, Field: "payload", Message: "first message must be WorkerRegistration",
})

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
		return refuseRegistration("worker_id", "registration must not be nil")
	}
	if strings.TrimSpace(reg.GetWorkerId()) == "" {
		return refuseRegistration("worker_id", "worker_id must be non-empty")
	}
	if len(reg.GetWorkerId()) > maxWorkerIDLen {
		return refuseRegistration("worker_id", "worker_id exceeds %d bytes", maxWorkerIDLen)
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
		return refuseRegistration("queues", "too many queues: max %d", maxQueuesPerWorker)
	}
	for _, queue := range reg.GetQueues() {
		if strings.TrimSpace(queue) == "" {
			return refuseRegistration("queues", "queue must be non-empty")
		}
		if len(queue) > maxQueueNameBytes {
			return refuseRegistration("queues", "queue exceeds %d bytes", maxQueueNameBytes)
		}
	}
	return nil
}

func validateRegisteredJobSlugs(reg *workerv1.WorkerRegistration) error {
	if len(reg.GetJobSlugs()) > maxJobSlugsPerWorker {
		return refuseRegistration("job_slugs", "too many job_slugs: max %d", maxJobSlugsPerWorker)
	}
	for _, slug := range reg.GetJobSlugs() {
		if strings.TrimSpace(slug) == "" {
			return refuseRegistration("job_slugs", "job_slug must be non-empty")
		}
		if len(slug) > maxJobSlugBytes {
			return refuseRegistration("job_slugs", "job_slug exceeds %d bytes", maxJobSlugBytes)
		}
	}
	return nil
}

func validateRegisteredMetadata(reg *workerv1.WorkerRegistration) error {
	if len(reg.GetMetadata()) > maxRegistrationMetadataEntries {
		return refuseRegistration("metadata", "too many metadata entries: max %d", maxRegistrationMetadataEntries)
	}
	for key, value := range reg.GetMetadata() {
		if strings.TrimSpace(key) == "" {
			return refuseRegistration("metadata", "metadata key must be non-empty")
		}
		if len(key) > maxRegistrationMetadataKeyBytes {
			return refuseRegistration("metadata", "metadata key exceeds %d bytes", maxRegistrationMetadataKeyBytes)
		}
		if len(value) > maxRegistrationMetadataValueBytes {
			return refuseRegistration("metadata", "metadata value exceeds %d bytes", maxRegistrationMetadataValueBytes)
		}
	}
	return nil
}

func validateRegisteredLoad(reg *workerv1.WorkerRegistration) error {
	if len(reg.GetInFlightTasks()) > maxInFlightTasks {
		return refuseRegistration("in_flight_tasks", "too many in-flight tasks: max %d", maxInFlightTasks)
	}
	if reg.GetSlotsTotal() < 0 {
		return refuseRegistration("slots_total", "slots_total must be non-negative")
	}
	if reg.GetSlotsTotal() > maxSlotsPerWorker {
		return refuseRegistration("slots_total", "slots_total exceeds %d", maxSlotsPerWorker)
	}
	if reg.GetSlotsAvailable() < 0 {
		return refuseRegistration("slots_available", "slots_available must be non-negative")
	}
	if reg.GetSlotsAvailable() > reg.GetSlotsTotal() {
		return refuseRegistration("slots_available", "slots_available exceeds slots_total")
	}
	return nil
}

func validateRegisteredDescription(reg *workerv1.WorkerRegistration) error {
	if len(reg.GetHostname()) > maxHostnameBytes {
		return refuseRegistration("hostname", "hostname exceeds %d bytes", maxHostnameBytes)
	}
	if len(reg.GetSdkVersion()) > maxSDKVersionBytes {
		return refuseRegistration("sdk_version", "sdk_version exceeds %d bytes", maxSDKVersionBytes)
	}
	if len(reg.GetSdkLanguage()) > maxSDKLanguageBytes {
		return refuseRegistration("sdk_language", "sdk_language exceeds %d bytes", maxSDKLanguageBytes)
	}
	if len(reg.GetName()) > maxNameBytes {
		return refuseRegistration("name", "name exceeds %d bytes", maxNameBytes)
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
