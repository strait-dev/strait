package workers

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"strait/internal/domain"
	"strait/internal/pubsub"
	"strait/internal/store"
	workerv1 "strait/internal/workers/proto/workerv1"
	"strait/internal/workers/protocol"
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
//  7. Server sends DrainNotice when it shuts down, and ends the stream once the worker has no
//     call left or the grace period is over. Client sends DrainRequest when it shuts down itself,
//     and Server answers DrainConfirmed, after which it sends no TaskAssignment on the stream.
//  8. On disconnect: server deregisters the worker and emits an audit event.
//
//nolint:gocognit,gocyclo,maintidx,cyclop // Authentication, registration and cleanup of a worker stream stay in order.
func (s *workerService) StreamTasks(stream workerv1.WorkerService_StreamTasksServer) (ended error) {
	ctx := stream.Context()
	if !s.streams.enter() {
		return errGatewayDraining
	}
	defer s.streams.leave()

	// Authenticate the connecting worker via the Bearer API key in gRPC metadata.
	apiKey, err := resolveAPIKeyFromContextWithLimitAndResolver(ctx, s.apiKeyLookupResolver(), s.authLimiter)
	if err != nil {
		return err
	}
	ctx = withAPIKeyContext(ctx, apiKey)
	apiKeyExpiresAt, apiKeyHasExpiry := APIKeyExpiresAtFromContext(ctx)

	connection, err := s.reserveWorkerConnection(ctx, apiKey)
	if err != nil {
		return err
	}
	var registered registeredWorkerStream
	defer func() {
		if registered.worker != nil {
			// A running flush may still be renewing the reservation.
			s.liveness.quiesce()
		}
		connection.release()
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

	firstMsg, err := recvWorkerRegistrationMessage(ctx, stream, revokeKeySub, apiKey.ID, apiKeyExpiresAt, apiKeyHasExpiry, s.firstMessageTimeout(), s.registry.draining)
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
	projectID := apiKey.ProjectID
	apiKeyExpiresAt, apiKeyHasExpiry = APIKeyExpiresAtFromContext(ctx)
	revokeKeySub, expireKeySub, err = s.ensureAPIKeyControlSubscriptions(ctx, apiKey.ID, revokeKeySub, expireKeySub)
	if err != nil {
		return err
	}
	readRunID(firstMsg)
	reg, err := workerRegistrationFromFirstMessage(firstMsg)
	if err != nil {
		return err
	}
	// The span covers the registration and not the life of the stream, which may be days.
	connectCtx, connect := s.startMessageSpan(ctx, workerMessageRegistration, projectID, reg.GetWorkerId(), "")
	defer func() {
		failMessageSpan(connect, ended)
		connect.End()
	}()
	// The version comes first: what another version means by a field is not known.
	upgradeNotice, err := checkProtocolVersion(s.protocolReleases(), reg.GetProtocolVersion())
	if err != nil {
		return err
	}
	if err := validateRegistration(reg); err != nil {
		return err
	}
	cleanRegisteredDescription(reg)
	token, issued, err := s.newStreamToken(apiKey, reg.GetWorkerId(), keyCheckedAt)
	if err != nil {
		return refusef(workerv1.ErrorCode_ERROR_CODE_UNAVAILABLE, "the server could not issue a connection token")
	}
	configureGRPCSentryWorkerScope(ctx, reg.GetWorkerId(), reg.GetName(), reg.GetHostname(), reg.GetSdkLanguage(), reg.GetSdkVersion())

	// The row is written before anything else is done for this worker id: a
	// refusal means the id belongs to a live worker of another API key or environment,
	// or to one whose tasks are still open.
	// Workflows are registered before the worker has its entry, so a gateway never routes a call
	// to it on a registration that is not stored. A refused workflow does not refuse the stream.
	served := s.registerWorkerWorkflows(connectCtx, apiKey, reg)
	err = s.registry.writeRow(func() error {
		defer s.registry.takeTurn(projectID, reg.GetWorkerId())()
		registered, err = s.registerWorkerStream(connectCtx, apiKey, projectID, reg, token, connection, served)
		if err != nil {
			return err
		}
		return s.dbUpsertWorker(connectCtx, registered.worker)
	})
	switch {
	case registered.worker == nil:
		return err
	case errors.Is(err, store.ErrWorkerIDInUse):
		s.registry.Deregister(reg.GetWorkerId(), registered.worker.regToken)
		return refusef(workerv1.ErrorCode_ERROR_CODE_WORKER_ID_IN_USE, "register worker: %v", store.ErrWorkerIDInUse)
	case err != nil:
		slog.Warn("grpc worker registration: not recorded", fieldWorkerID, reg.GetWorkerId(), fieldError, err)
		s.releaseLostStream(ctx, projectID, registered.worker)
		return errRegistrationNotStored
	case s.registry.isDraining():
		// The drain began after the worker got its entry. It reports its calls to the next server.
		s.releaseLostStream(ctx, projectID, registered.worker)
		return errGatewayDraining
	}
	recordWorkerStreamsOpen(ctx, reg.GetQueues(), 1)

	// Reconcile in-flight tasks from the registration (reconnect recovery).
	// Passing workerID enables the adversarial ownership check.
	closed, err := s.settleTasksOfWorker(connectCtx, registered.worker, reg.GetInFlightTasks())
	if err != nil {
		recordWorkerStreamsOpen(ctx, reg.GetQueues(), -1)
		recordWorkerStreamDisconnect(ctx, streamDisconnectReason(err))
		s.releaseLostStream(ctx, projectID, registered.worker)
		return err
	}

	// Nothing refuses the stream from here on, so the event may be stored later than now.
	registered.worker.announced.Store(true)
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

	// The send loop has not started, so these come before every assignment.
	sendWorkerRegistrationAck(stream, reg.GetWorkerId())
	s.sendConnected(stream, issued, upgradeNotice, served.answer)
	s.stopClosedCalls(stream, registered.worker, closed)
	connect.End()

	// Clean up on any exit path. Pass the per-registration token so a stale
	// goroutine cannot evict a live replacement that registered under the
	// same WorkerID after a reconnect race.
	myToken := registered.worker.regToken
	loops := newStreamLoops(ctx)
	defer loops.release(ctx)
	var streamEndErr error
	defer func() {
		recordWorkerStreamsOpen(context.Background(), reg.GetQueues(), -1)
		recordWorkerStreamDisconnect(context.Background(), streamDisconnectReason(streamEndErr))
		s.cleanupRegistration(projectID, reg.GetWorkerId(), myToken)
	}()

	handlerGate := &streamHandlerGate{}
	// After a panic, a result read once the loops are released would have no goroutine to store
	// it and would keep its slot for good. So the gate closes first on every path.
	defer handlerGate.closeAndWait()
	firstErr := s.runWorkerStreamLoops(workerStreamLoopConfig{
		loops:                       loops,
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
	if errors.Is(firstErr, io.EOF) {
		// The worker closed its side, which is how a stream ends normally.
		firstErr = nil
	}
	streamEndErr = firstErr
	// A result the worker sent just before it closed the stream is still being
	// recorded by its handler; let it commit before cleanup requeues open tasks.
	handlerGate.closeAndWait()
	if handlerGate.resultUnstored() {
		s.releaseLostStream(ctx, projectID, registered.worker)
		if firstErr == nil {
			// The worker has closed and must learn that its last result was not taken.
			streamEndErr = errTaskResultNotStored
			return errTaskResultNotStored
		}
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
	connection workerConnection,
	served workerWorkflows,
) (registeredWorkerStream, error) {
	queued := sendQueueSize
	if s.delivery != nil {
		queued += int(reg.GetSlotsTotal())
	}
	sendCh := make(chan *workerv1.ServerMessage, queued)
	cw := newConnectedWorkerFromRegistration(reg, apiKey, projectID, sendCh)
	cw.CodeVersion, cw.Workflows = served.codeVersion, served.served
	cw.token = token
	cw.live = newStreamLiveness(connection.reservationID, cw.Status, time.Now())
	cw.live.renewedAt = connection.reservedAt
	err := s.registry.Register(cw)
	if s.delivery != nil {
		// Their engines offer tasks the replaced stream never sent to other workers.
		s.delivery.decline(ctx, cw.unsent)
	}
	if errors.Is(err, errGatewayDraining) {
		return registeredWorkerStream{}, err
	}
	if err != nil {
		return registeredWorkerStream{}, refusef(workerv1.ErrorCode_ERROR_CODE_WORKER_ID_IN_USE, "register worker: %v", err)
	}

	return registeredWorkerStream{worker: cw, sendCh: sendCh}, nil
}

func workerRegistrationFromFirstMessage(msg *workerv1.WorkerMessage) (*workerv1.WorkerRegistration, error) {
	reg := msg.GetRegistration()
	if reg == nil || protocol.OnWorkerMessage(protocol.StateConnecting, string(workerMessageKindOf(msg))) != protocol.ActionHandle {
		return nil, errFirstMessageNotRegistration
	}
	return reg, nil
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

func (s *workerService) sendConnected(
	stream workerv1.WorkerService_StreamTasksServer, token *workerv1.ConnectionToken, upgradeNotice string,
	workflows []*workerv1.WorkflowRegistered,
) {
	_ = stream.Send(&workerv1.ServerMessage{Payload: &workerv1.ServerMessage_Connected{Connected: &workerv1.Connected{
		ProtocolVersion: s.protocolReleases().Newest().String(),
		ConnectionToken: token,
		UpgradeNotice:   upgradeNotice,
		Workflows:       workflows,
	}}})
}

// registeredJobs is the list of jobs a registration stands for.
func registeredJobs(reg *workerv1.WorkerRegistration) []string {
	if reg.GetNoJobs() {
		return []string{noJob}
	}
	return reg.GetJobSlugs()
}

func newConnectedWorkerFromRegistration(
	reg *workerv1.WorkerRegistration,
	apiKey *domain.APIKey,
	projectID string,
	sendCh chan *workerv1.ServerMessage,
) *ConnectedWorker {
	reported := map[string]struct{}{}
	for _, t := range reg.GetInFlightTasks() {
		if stillRuns(t) {
			reported[t.GetAssignmentId()] = struct{}{}
		}
	}
	return &ConnectedWorker{
		WorkerID:         reg.GetWorkerId(),
		ProjectID:        projectID,
		EnvironmentID:    apiKey.EnvironmentID,
		APIKeyID:         apiKey.ID,
		ReadsSignedCalls: reg.GetReadsSignedCalls(),
		Name:             reg.GetName(),
		Hostname:         reg.GetHostname(),
		SDKVersion:       reg.GetSdkVersion(),
		SDKLanguage:      reg.GetSdkLanguage(),
		ProtocolVersion:  reg.GetProtocolVersion(),
		Queues:           reg.GetQueues(),
		JobSlugs:         registeredJobs(reg),
		SlotsTotal:       reg.GetSlotsTotal(),
		SlotsAvailable:   reg.GetSlotsAvailable(),
		Status:           wordActive,
		SendCh:           sendCh,
		revokeCh:         make(chan struct{}),
		abortCh:          make(chan struct{}),
		handoff:          newStreamHandoff(),
		reported:         reported,
	}
}

// defaultWorkerConnectionLease is the lease with no heartbeat timeout set.
const defaultWorkerConnectionLease = 90 * time.Second

func (s *workerService) workerConnectionLease() time.Duration {
	if s.cfg != nil && s.cfg.WorkerHeartbeatTimeout > 0 {
		return s.cfg.WorkerHeartbeatTimeout * 3
	}
	return defaultWorkerConnectionLease
}

// defaultRegistrationTimeout is how long a stream may stay open without its first
// message. It holds a place in the stream limits from its start.
const defaultRegistrationTimeout = 10 * time.Second

func (s *workerService) firstMessageTimeout() time.Duration {
	if s.registrationTimeout > 0 {
		return s.registrationTimeout
	}
	return defaultRegistrationTimeout
}

//nolint:maintidx,gocyclo,cyclop // Key revocation, expiry and a drain must end the wait for registration; the cases stay together.
func recvWorkerRegistrationMessage(
	ctx context.Context,
	stream workerv1.WorkerService_StreamTasksServer,
	revokeKeySub *pubsub.Subscription,
	apiKeyID string,
	apiKeyExpiresAt time.Time,
	apiKeyHasExpiry bool,
	timeout time.Duration,
	draining <-chan struct{},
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
	// A Recv still blocked when this returns is ended by the return of the
	// handler, so only one that delivered is waited for.
	loops := newStreamLoops(ctx)
	defer loops.release(ctx)
	receiving := &streamListeners{loops: loops}
	goStreamLoop(receiving, loopRegistration, func(err error) { recvCh <- recvResult{err: err} }, func() {
		msg, err := stream.Recv()
		recvCh <- recvResult{msg: msg, err: err}
	})

	for {
		select {
		case res := <-recvCh:
			receiving.wait()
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
		case <-draining:
			return nil, errGatewayDraining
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
// Slot-count checks defend the dispatcher: reserveStream ranks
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
		validateRegisteredText,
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
	if reg.GetNoJobs() && len(reg.GetJobSlugs()) > 0 {
		return refuseRegistration("no_jobs", "no_jobs must not be set together with job_slugs")
	}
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

// cleanRegisteredDescription makes the text that only people read storable. It names nothing, so a host
// name that was read from a file with its line end is no reason to refuse the worker.
func cleanRegisteredDescription(reg *workerv1.WorkerRegistration) {
	clean := func(text string) string {
		return strings.TrimSpace(strings.Map(func(r rune) rune {
			if unicode.IsControl(r) {
				return ' '
			}
			return r
		}, strings.ToValidUTF8(text, "")))
	}
	reg.Hostname = clean(reg.GetHostname())
	reg.SdkVersion = clean(reg.GetSdkVersion())
}

// validateRegisteredText refuses names the database does not store, or that break the lines they are
// shown in. The rows of many workers are written in one statement, so a value that fails its statement
// would fail it for all of them.
func validateRegisteredText(reg *workerv1.WorkerRegistration) error {
	for _, field := range []struct {
		name   string
		values []string
	}{
		{name: "worker_id", values: []string{reg.GetWorkerId()}},
		{name: "queues", values: reg.GetQueues()},
		{name: "job_slugs", values: reg.GetJobSlugs()},
	} {
		for _, value := range field.values {
			if !utf8.ValidString(value) || strings.ContainsFunc(value, unicode.IsControl) {
				return refuseRegistration(field.name, "%s must be valid UTF-8 without control characters", field.name)
			}
		}
	}
	return nil
}

// settleTasksOfWorker records what the worker reported of the tasks it had, and ends those it no longer
// has. A process that dispatches to its workers itself goes on without the second part when it fails:
// its own tasks do not depend on it. It returns the calls the worker has to stop.
func (s *workerService) settleTasksOfWorker(
	ctx context.Context, w *ConnectedWorker, reported []*workerv1.InFlightTask,
) (closed []*workerv1.InFlightTask, err error) {
	if err := s.reconcileInFlightTasks(ctx, w.WorkerID, w.ProjectID, reported); err != nil {
		return nil, err
	}
	closed, err = s.settleEarlierTasks(ctx, w, reported)
	if err == nil {
		return closed, nil
	}
	slog.Warn("grpc worker registration: tasks of earlier streams not settled",
		fieldWorkerID, w.WorkerID, fieldProjectID, w.ProjectID, fieldError, err)
	if s.delivery == nil {
		return nil, nil
	}
	return nil, errRegistrationNotStored
}

// dbUpsertWorker writes the worker row and its first stream lease in one
// statement at registration, without waiting for the next liveness flush. In a process that
// dispatches to its workers itself it returns an error only for
// store.ErrWorkerIDInUse; any other failure is logged, and the next flush writes
// the row. In a gateway the row is how engines find the worker, and what keeps an
// older stream from speaking for it, so every failure is returned. Its time is
// bounded, because the shutdown of the server waits for it.
func (s *workerService) dbUpsertWorker(ctx context.Context, cw *ConnectedWorker) error {
	ctx, cancel := context.WithTimeout(ctx, deliveryStatementTimeout)
	defer cancel()
	row := workerRow(s.registry.snapshotOf(cw), s.gatewayID())
	row.StreamLease = s.workerConnectionLease()
	if err := s.queries.RegisterWorker(ctx, row); err != nil {
		if s.delivery != nil || errors.Is(err, store.ErrWorkerIDInUse) {
			return err
		}
		slog.Warn("grpc: immediate db upsert on registration failed",
			fieldWorkerID, cw.WorkerID,
			fieldError, err,
		)
		return nil
	}
	s.registry.stored(cw.regToken)
	return nil
}
