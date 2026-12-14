package workers

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/types/known/timestamppb"

	straitcrypto "strait/internal/crypto"
	"strait/internal/domain"
	workerv1 "strait/internal/workers/proto/workerv1"
)

const (
	// connectionTokenTTL is how long a connection token lives, and so how long a
	// stream lives after its API key was last read. It is the bound on a
	// revocation whose message was lost (specs/streamauth).
	connectionTokenTTL = 5 * time.Minute
	// minTokenRefreshDelay keeps a worker whose key is about to expire from asking
	// again and again for a token that cannot live longer.
	minTokenRefreshDelay = time.Second
	// tokenRefreshRetryAfter is when a worker asks again after the key could not be
	// read. It leaves several tries before the token ends.
	tokenRefreshRetryAfter = 5 * time.Second
	// maxConnectionTokenBytes is far above the size of a token with the longest
	// worker ID.
	maxConnectionTokenBytes = 4 << 10

	// Each refresh reads the database, so one stream asks no faster than this.
	tokenRefreshesPerSecond = 1
	tokenRefreshesBurst     = 5
)

var (
	// errConnectionTokenRefused closes a stream that showed a token which is not
	// its own, or is over. It does not say which.
	errConnectionTokenRefused = &streamCloseError{
		code:   codes.Unauthenticated,
		reason: "token_refused",
		msg:    "connection token refused",
		detail: workerv1.ErrorCode_ERROR_CODE_AUTH_FAILED,
	}
	// errConnectionTokenEnded closes a stream whose worker got no new token in time.
	// The worker may connect again, which checks its key.
	errConnectionTokenEnded = &streamCloseError{
		code:   codes.DeadlineExceeded,
		reason: "token_ended",
		msg:    "the connection token ended and was not refreshed; connect again",
		detail: workerv1.ErrorCode_ERROR_CODE_STREAM_STALLED,
	}
)

// streamToken is the connection token of one stream: an extra proof beside the API
// key, which the stream still depends on. The goroutine of listenForAPIKeyExpiry
// owns endsAt; the receive loop only hands over what the worker sent.
type streamToken struct {
	signingKey string
	claims     straitcrypto.ConnectionTokenClaims
	ttl        time.Duration
	// endsAt is when the stream closes unless the key is read again before.
	endsAt time.Time
	// expiresAt is what the newest token says. It is earlier than endsAt when the
	// key ends first, and by less than a second otherwise.
	expiresAt time.Time
	asked     chan string
}

// newStreamToken issues the first token of a stream whose key was found active by
// a check that began at checkedAt.
func (s *workerService) newStreamToken(key *domain.APIKey, workerID string, checkedAt time.Time) (*streamToken, *workerv1.ConnectionToken, error) {
	t := &streamToken{
		signingKey: s.tokenSigningKey,
		ttl:        connectionTokenTTL,
		asked:      make(chan string, 1),
		claims: straitcrypto.ConnectionTokenClaims{
			ProjectID: key.ProjectID, EnvironmentID: key.EnvironmentID, WorkerID: workerID, APIKeyID: key.ID,
		},
	}
	if s.tokenTTL > 0 {
		t.ttl = s.tokenTTL
	}
	issued, err := t.issue(key, checkedAt)
	if err != nil {
		return nil, nil, err
	}
	return t, issued, nil
}

// issue signs the next token. Its life counts from checkedAt, the moment before the
// key was read, so a key revoked while the answer was on its way gains nothing. It
// never ends after the key does.
func (t *streamToken) issue(key *domain.APIKey, checkedAt time.Time) (*workerv1.ConnectionToken, error) {
	endsAt := checkedAt.Add(t.ttl)
	expiresAt := endsAt
	if keyEnd, ok := workerAPIKeyExpiresAt(key); ok && keyEnd.Before(expiresAt) {
		expiresAt = keyEnd
	}
	// A token holds its expiry in whole seconds. What the worker is told is the same.
	expiresAt = expiresAt.Truncate(time.Second)
	signed, err := straitcrypto.SignConnectionToken(t.signingKey, t.claims, checkedAt, expiresAt)
	if err != nil {
		return nil, err
	}
	t.endsAt, t.expiresAt = endsAt, expiresAt
	return &workerv1.ConnectionToken{
		Token:          signed,
		ExpiresAt:      timestamppb.New(expiresAt),
		RefreshAfterMs: max(time.Until(expiresAt)*2/3, minTokenRefreshDelay).Milliseconds(),
	}, nil
}

// owns reports whether token is one this stream got and can still show: the same
// project, environment, worker and API key.
func (t *streamToken) owns(token string, now time.Time) bool {
	claims, err := straitcrypto.ParseConnectionToken(t.signingKey, token, now)
	return err == nil && claims == t.claims
}

// requestRefresh hands a refresh to the goroutine that owns the token. One that
// already waits there answers this one too.
func (t *streamToken) requestRefresh(token string) {
	if t == nil {
		return
	}
	select {
	case t.asked <- token:
	default:
	}
}

// refreshToken answers a token_refresh. It reads the API key from the database,
// never from the auth cache, and only a key that is active and still allows worker
// connections gets a new token. A non-nil error ends the stream. A key that could
// not be read ends nothing: the worker asks again, and the stream closes when its
// token ends.
func (s *workerService) refreshToken(ctx context.Context, cw *ConnectedWorker, shown string) (*domain.APIKey, *workerv1.ServerMessage, error) {
	token := cw.token
	checkedAt := time.Now()
	if !token.owns(shown, checkedAt) {
		recordTokenRefresh(ctx, "refused")
		return nil, nil, errConnectionTokenRefused
	}
	key, err := s.checkAPIKey(ctx, token.claims.ProjectID, token.claims.APIKeyID)
	if err == nil && (key == nil || key.EnvironmentID != token.claims.EnvironmentID || !apiKeyAllowsWorkerConnections(key)) {
		err = errAPIKeyRevoked
	}
	switch {
	case errors.Is(err, errAPIKeyRevoked), errors.Is(err, errAPIKeyExpired):
		recordTokenRefresh(ctx, "key_ended")
		return nil, nil, err
	case err != nil:
		recordTokenRefresh(ctx, "unavailable")
		slog.WarnContext(ctx, "grpc worker token refresh could not read the api key, keeping stream until its token ends",
			fieldWorkerID, cw.WorkerID, fieldProjectID, cw.ProjectID, fieldError, err)
		return nil, &workerv1.ServerMessage{Payload: &workerv1.ServerMessage_Error{Error: &workerv1.ErrorDetail{
			Code:         workerv1.ErrorCode_ERROR_CODE_UNAVAILABLE,
			Message:      "the connection token could not be refreshed now; ask again",
			RetryAfterMs: tokenRefreshRetryAfter.Milliseconds(),
		}}}, nil
	}
	issued, err := token.issue(key, checkedAt)
	if err != nil {
		return nil, nil, err
	}
	recordTokenRefresh(ctx, "refreshed")
	return key, &workerv1.ServerMessage{Payload: &workerv1.ServerMessage_ConnectionToken{ConnectionToken: issued}}, nil
}

func recordTokenRefresh(ctx context.Context, outcome string) {
	grpcMetrics.tokenRefreshes.Add(ctx, 1, metric.WithAttributes(attribute.String("outcome", outcome)))
}
