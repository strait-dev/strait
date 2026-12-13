package workers

import (
	"context"
	"errors"
	"fmt"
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
