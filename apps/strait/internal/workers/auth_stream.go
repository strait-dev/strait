package workers

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"strait/internal/domain"
	"strait/internal/pubsub"
	workerv1 "strait/internal/workers/proto/workerv1"
)

//nolint:unparam // the identifiers are the stable test seam for the listener
func (s *workerService) listenForAPIKeyRevocation(
	ctx context.Context,
	loops loopGroup,
	streamErr chan<- error,
	revokeKeySub *pubsub.Subscription,
	cw *ConnectedWorker,
	apiKeyID string,
	workerID string,
	projectID string,
) {
	s.listenForAPIKey(ctx, loops, streamErr, revokeKeySub, nil, time.Time{}, false, cw, apiKeyID, workerID, projectID)
}

// keyDeadline is when the API key of a stream ends, as far as the stream knows. It
// only moves earlier: a key gets a new end from a rotation, whose grace period can
// end after the key's own expiry, and the earlier of the two counts.
type keyDeadline struct {
	at    time.Time
	timer *time.Timer
}

// shorten moves the deadline to at when that is earlier.
func (d *keyDeadline) shorten(at time.Time) {
	if d.timer != nil && !at.Before(d.at) {
		return
	}
	d.stop()
	d.at, d.timer = at, time.NewTimer(time.Until(at))
}

func (d *keyDeadline) fired() <-chan time.Time {
	if d.timer == nil {
		return nil
	}
	return d.timer.C
}

func (d *keyDeadline) passed() bool { return d.timer != nil && !time.Now().Before(d.at) }

func (d *keyDeadline) stop() {
	if d.timer != nil {
		d.timer.Stop()
	}
}

// listenForAPIKeyExpiry ends the stream when its API key expires, when the grace
// period of a rotated key is over, and when its connection token ends without a
// refresh. It also answers the refreshes, so that one goroutine owns every deadline
// of the stream (specs/streamauth). cw may be nil for a stream with no token.
//
//nolint:unparam // the identifiers are the stable test seam for the listener
func (s *workerService) listenForAPIKeyExpiry(
	ctx context.Context,
	loops loopGroup,
	streamErr chan<- error,
	expiresAt time.Time,
	hasExpiry bool,
	expireKeySub *pubsub.Subscription,
	cw *ConnectedWorker,
	apiKeyID string,
	workerID string,
	projectID string,
) {
	s.listenForAPIKey(ctx, loops, streamErr, nil, expireKeySub, expiresAt, hasExpiry, cw, apiKeyID, workerID, projectID)
}

// listenForAPIKey runs the one goroutine of a stream that watches its API key:
// revocation and expiry signals, the key deadline, the connection token and
// refreshes, and local revocations. Revocation and expiry shared one goroutine
// and one tick task per stream.
func (s *workerService) listenForAPIKey(
	ctx context.Context,
	loops loopGroup,
	streamErr chan<- error,
	revokeKeySub, expireKeySub *pubsub.Subscription,
	expiresAt time.Time,
	hasExpiry bool,
	cw *ConnectedWorker,
	apiKeyID string,
	workerID string,
	projectID string,
) {
	watch := &streamKeyWatch{
		service: s, cw: cw, apiKeyID: apiKeyID, workerID: workerID, projectID: projectID,
		sub: expireKeySub, revokeSub: revokeKeySub,
	}
	if hasExpiry {
		watch.key.shorten(expiresAt)
	}
	goStreamLoop(loops, loopKeyWatch, reportStreamEnd(streamErr), func() {
		defer watch.close()
		err := watch.run(ctx)
		// The reason goes first: closing the other streams of the key also wakes their
		// key watchers.
		streamErr <- err
		if apiKeyEnded(err) {
			s.registry.CloseByAPIKey(apiKeyID)
		}
	})
}

// streamKeyWatch is the state of listenForAPIKeyExpiry. Only its goroutine uses it.
type streamKeyWatch struct {
	service   *workerService
	cw        *ConnectedWorker
	apiKeyID  string
	workerID  string
	projectID string
	sub       *pubsub.Subscription
	// revokeSub delivers this API key's revocation signal.
	revokeSub *pubsub.Subscription

	key keyDeadline
	// tokenTimer fires when the connection token ends. It is nil for a stream with
	// no token.
	tokenTimer *time.Timer
	// answer waits for room in the send buffer. A later answer replaces it.
	answer *workerv1.ServerMessage
}

func (w *streamKeyWatch) close() {
	w.key.stop()
	if w.tokenTimer != nil {
		w.tokenTimer.Stop()
	}
	if w.sub != nil {
		w.sub.Close()
	}
	if w.revokeSub != nil {
		w.revokeSub.Close()
	}
}

// run returns why the stream ends, or nil when it ended by itself.
//
//nolint:gocognit,gocyclo,cyclop,maintidx // One flat case for each event that concerns the key of a stream.
func (w *streamKeyWatch) run(ctx context.Context) error {
	var signals, revokeSignals <-chan []byte
	var reconnected, overflowed, revokeCh <-chan struct{}
	if w.sub != nil {
		signals = w.sub.Ch
		reconnected, overflowed = w.sub.Reconnected(), w.sub.Overflowed()
	}
	if w.revokeSub != nil {
		revokeSignals = w.revokeSub.Ch
	}
	if w.cw != nil {
		revokeCh = w.cw.revokeCh
	}
	var refreshes <-chan string
	var tokenEnded <-chan time.Time
	if token := w.token(); token != nil {
		refreshes = token.asked
		w.tokenTimer = time.NewTimer(time.Until(token.endsAt))
		tokenEnded = w.tokenTimer.C
	}
	// The revocation and expiry channels share a connection, so one re-read here
	// covers both after messages may have been lost.
	var recheck apiKeyRecheck
	defer recheck.stop()
	for {
		// A refresh that is ready together with the deadline must not win.
		if w.key.passed() {
			return w.endKey(ctx, errAPIKeyExpired, "deadline")
		}
		var sendCh chan<- *workerv1.ServerMessage
		if w.answer != nil {
			sendCh = w.cw.SendCh
		}
		select {
		case <-ctx.Done():
			return nil
		case _, ok := <-revokeSignals:
			// Only a delivered message revokes. A subscription that ended says
			// nothing about the key.
			if !ok {
				revokeSignals = nil
				continue
			}
			slog.Info("grpc worker api key revoked, closing stream",
				fieldWorkerID, w.workerID,
				"api_key_id", w.apiKeyID,
				fieldProjectID, w.projectID,
			)
			// Also close via registry so co-located streams for the same key are notified.
			w.service.registry.CloseByAPIKey(w.apiKeyID)
			return errAPIKeyRevoked
		case <-revokeCh:
			// A reconnect under the same worker ID ends this stream, and the key is
			// still fine. The worker must not be told that its key ended.
			if w.cw.handoff.wasReplaced() {
				return errStreamReplaced
			}
			// Triggered locally by registry.CloseByAPIKey from another goroutine.
			slog.Info("grpc worker api key revoked (local signal), closing stream",
				fieldWorkerID, w.workerID,
				"api_key_id", w.apiKeyID,
			)
			return errAPIKeyRevoked
		case payload, ok := <-signals:
			if !ok {
				signals = nil
				continue
			}
			end, err := parseAPIKeyExpirySignal(payload)
			if err != nil {
				slog.WarnContext(ctx, "grpc worker api key expiry signal invalid, closing stream",
					fieldWorkerID, w.workerID, "api_key_id", w.apiKeyID, fieldProjectID, w.projectID, fieldError, err)
				return w.endKey(ctx, errAPIKeyExpired, "invalid signal")
			}
			w.key.shorten(end)
		case <-reconnected:
			recheck.schedule()
		case <-overflowed:
			recheck.schedule()
		case <-recheck.due:
			if err := w.recheck(ctx, &recheck); err != nil {
				return w.endKey(ctx, err, "read after a control channel gap")
			}
		case <-w.key.fired():
			return w.endKey(ctx, errAPIKeyExpired, "deadline")
		case shown := <-refreshes:
			if err := w.refresh(ctx, shown); err != nil {
				return err
			}
		case <-tokenEnded:
			slog.InfoContext(ctx, "grpc worker connection token ended without a refresh, closing stream",
				fieldWorkerID, w.workerID, "api_key_id", w.apiKeyID, fieldProjectID, w.projectID)
			return errConnectionTokenEnded
		case sendCh <- w.answer:
			w.answer = nil
		}
	}
}

func (w *streamKeyWatch) token() *streamToken {
	if w.cw == nil {
		return nil
	}
	return w.cw.token
}

// endKey notes why the key is over. The listener then closes every stream of the key
// on this node.
func (w *streamKeyWatch) endKey(ctx context.Context, reason error, seenBy string) error {
	slog.InfoContext(ctx, "grpc worker api key no longer valid, closing stream",
		fieldWorkerID, w.workerID, "api_key_id", w.apiKeyID, fieldProjectID, w.projectID, "reason", reason, "seen_by", seenBy)
	return reason
}

// recheck reads the key after a gap in the control channels. An error ends the
// stream; a key that could not be read is read again later.
func (w *streamKeyWatch) recheck(ctx context.Context, recheck *apiKeyRecheck) error {
	key, err := w.service.checkAPIKey(ctx, w.projectID, w.apiKeyID)
	if apiKeyEnded(err) {
		return err
	}
	if err != nil {
		slog.DebugContext(ctx, "grpc worker api key re-read failed, keeping stream",
			fieldWorkerID, w.workerID, "api_key_id", w.apiKeyID, fieldError, err)
		recheck.retry()
		return nil
	}
	*recheck = apiKeyRecheck{}
	w.follow(key)
	return nil
}

// refresh answers one token_refresh. A non-nil error ends the stream.
func (w *streamKeyWatch) refresh(ctx context.Context, shown string) error {
	token := w.token()
	if token == nil || !time.Now().Before(token.expiresAt) {
		return errConnectionTokenEnded
	}
	// A slow read must not hold back the deadlines this goroutine watches.
	endsAt := token.endsAt
	if w.key.timer != nil && w.key.at.Before(endsAt) {
		endsAt = w.key.at
	}
	readCtx, cancel := context.WithDeadline(ctx, endsAt)
	defer cancel()
	readCtx, span := w.service.startMessageSpan(readCtx, workerMessageTokenRefresh, w.projectID, w.workerID, "")
	key, answer, err := w.service.refreshToken(readCtx, w.cw, shown)
	failMessageSpan(span, err)
	span.End()
	if apiKeyEnded(err) {
		return w.endKey(ctx, err, "token refresh")
	}
	if err != nil {
		slog.WarnContext(ctx, "grpc worker connection token refused, closing stream",
			fieldWorkerID, w.workerID, "api_key_id", w.apiKeyID, fieldProjectID, w.projectID, fieldError, err)
		return err
	}
	w.answer = answer
	if key != nil {
		w.follow(key)
		w.tokenTimer.Reset(time.Until(token.endsAt))
	}
	return nil
}

// follow takes over the end of a key that was just read.
func (w *streamKeyWatch) follow(key *domain.APIKey) {
	if end, ok := workerAPIKeyExpiresAt(key); ok {
		w.key.shorten(end)
	}
}

func apiKeyEnded(err error) bool {
	return errors.Is(err, errAPIKeyRevoked) || errors.Is(err, errAPIKeyExpired)
}

func parseAPIKeyExpirySignal(payload []byte) (time.Time, error) {
	deadline, err := time.Parse(time.RFC3339Nano, strings.TrimSpace(string(payload)))
	if err != nil {
		return time.Time{}, fmt.Errorf("parse api key expiry signal: %w", err)
	}
	return deadline, nil
}
