package workers

import (
	"context"
	"errors"
	"log/slog"
	"strconv"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"strait/internal/domain"
	workerv1 "strait/internal/workers/proto/workerv1"
)

// The limits of a worker stream are enforced here and nowhere else: how many streams a project
// and an API key may open, and how many log lines and tool messages one stream may send.

// streamLimitInterceptor makes every worker stream keep to its message limit.
func streamLimitInterceptor() grpc.StreamServerInterceptor {
	return func(srv any, ss grpc.ServerStream, _ *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		return handler(srv, newLimitedStream(ss, time.Now))
	}
}

// limitedStream delays the reads of a stream that sends counted messages faster than its
// limit, so gRPC flow control slows the worker and no message is lost. Only the receive loop
// uses it once the limit is set.
type limitedStream struct {
	grpc.ServerStream

	ctx context.Context //nolint:containedctx // grpc.ServerStream hands out its context through a method.
	now func() time.Time

	projectID string
	perSecond func() int64
	bucket    messageBucket
	delayed   bool
}

type limitedStreamKey struct{}

func newLimitedStream(ss grpc.ServerStream, now func() time.Time) *limitedStream {
	s := &limitedStream{
		ServerStream: ss, now: now,
		perSecond: func() int64 { return domain.DefaultWorkerMessagesPerSecond },
	}
	s.ctx = context.WithValue(ss.Context(), limitedStreamKey{}, s)
	return s
}

// Context returns the stream's context, which names the stream for limitMessages.
func (s *limitedStream) Context() context.Context { return s.ctx }

// limitMessages sets the message limit of the stream ctx belongs to. Until then the stream
// keeps to the default.
func limitMessages(ctx context.Context, projectID string, perSecond func() int64) {
	if s, ok := ctx.Value(limitedStreamKey{}).(*limitedStream); ok && perSecond != nil {
		s.projectID, s.perSecond = projectID, perSecond
	}
}

// RecvMsg returns the next message once the stream's limit has room for it. Heartbeats,
// results and every other message that is not counted return at once.
func (s *limitedStream) RecvMsg(m any) error {
	if err := s.ServerStream.RecvMsg(m); err != nil {
		return err
	}
	if msg, ok := m.(*workerv1.WorkerMessage); !ok || !countsTowardMessageLimit(workerMessageKindOf(msg)) {
		return nil
	}
	wait := s.reserve()
	if wait <= 0 {
		return nil
	}
	s.recordDelay()
	timer := time.NewTimer(wait)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-s.ctx.Done():
		return status.FromContextError(s.ctx.Err()).Err()
	}
}

// countsTowardMessageLimit is true for what a worker may send any amount of.
func countsTowardMessageLimit(kind workerMessageKind) bool {
	return kind == workerMessageLogLine || kind == workerMessageToolCatalog
}

// reserve takes the message's place in the bucket and returns how long until its turn. The
// bucket follows a change of the limit and keeps what it has spent.
func (s *limitedStream) reserve() time.Duration {
	rate := s.perSecond()
	if rate <= 0 {
		return 0
	}
	now := s.now()
	if perSecond := float64(rate); s.bucket.ratePerSecond != perSecond {
		burst := perSecond * domain.MessageBurstSeconds
		if s.bucket.ratePerSecond == 0 {
			s.bucket = newMessageBucket(perSecond, burst, now)
		} else {
			s.bucket.refill(now)
			s.bucket.ratePerSecond, s.bucket.burst = perSecond, burst
			s.bucket.tokens = min(s.bucket.tokens, burst)
		}
	}
	return s.bucket.reserve(now)
}

func (s *limitedStream) recordDelay() {
	grpcMetrics.messagesDelayed.Add(s.ctx, 1)
	if s.delayed {
		return
	}
	s.delayed = true
	slog.Warn("grpc worker stream is over its message limit; delaying its reads",
		fieldProjectID, s.projectID, "messages_per_second", s.perSecond())
}

// workerConnection is the place one stream holds in the stream limits.
type workerConnection struct {
	reservationID string
	// reservedAt is when its lease began.
	reservedAt time.Time
	release    func()
}

const (
	// maxStreamSlotLease bounds how long the streams of a gateway that died stay counted. Their workers
	// connect elsewhere at once and count a second time until then, so with more than half of a limit on
	// that gateway the rest wait for it. It is apart from the lease of the worker's row, which has to
	// outlast missed heartbeats: the gateway renews a slot by itself.
	maxStreamSlotLease = 20 * time.Second
	// workerQuotaRetryAfter is when a worker over a stream limit tries again. With the lease of a slot
	// it stays well under the 45 s in which workers have to be back after a gateway died.
	workerQuotaRetryAfter = 10 * time.Second
)

// streamSlotLease is how long a stream's place in the limits lasts without a renewal.
func streamSlotLease(workerLease time.Duration) time.Duration {
	return min(workerLease, maxStreamSlotLease)
}

// reserveWorkerConnection takes a place for the stream in the limits of its project and API
// key, and sets the stream's message limit. It comes right after authentication, so a stream
// that never registers is counted too. With no ConnectionLimit every stream is admitted.
func (s *workerService) reserveWorkerConnection(ctx context.Context, apiKey *domain.APIKey) (workerConnection, error) {
	if s.connectionLimit == nil {
		return workerConnection{release: func() {}}, nil
	}
	held := workerConnection{reservationID: uuid.Must(uuid.NewV7()).String(), reservedAt: time.Now(), release: func() {}}
	connection, err := s.connectionLimit.ReserveConnection(ctx, domain.WorkerConnectionRef{
		ProjectID: apiKey.ProjectID, APIKeyID: apiKey.ID, ReservationID: held.reservationID,
	}, streamSlotLease(s.workerConnectionLease()))
	if err != nil {
		return workerConnection{}, refuseConnection(ctx, apiKey.ProjectID, err)
	}
	if connection.Release != nil {
		held.release = connection.Release
	}
	limitMessages(ctx, apiKey.ProjectID, connection.MessagesPerSecond)
	return held, nil
}

// overLimit is a refusal by a limit, as opposed to a limit that could not be checked.
type overLimit interface {
	error
	OverLimit() (kind string, limit int64)
}

// refuseConnection answers a worker that got no place. Over a limit it is the quota error,
// with the same numbers in trailers as the REST API has in headers. Any other failure is the
// server's, and the worker tries again.
func refuseConnection(ctx context.Context, projectID string, err error) error {
	var over overLimit
	if !errors.As(err, &over) {
		slog.WarnContext(ctx, "grpc worker connection could not be counted; refusing it", fieldProjectID, projectID, fieldError, err)
		return refusef(workerv1.ErrorCode_ERROR_CODE_UNAVAILABLE, "the server could not check the worker connection limit")
	}
	_, limit := over.OverLimit()
	// Outside a gRPC call there is nobody to send trailers to.
	_ = grpc.SetTrailer(ctx, metadata.Pairs(
		"x-ratelimit-limit", strconv.FormatInt(limit, 10),
		"x-ratelimit-remaining", "0",
		"retry-after", strconv.Itoa(int(workerQuotaRetryAfter.Seconds())),
	))
	return refuseFor(workerQuotaRetryAfter, workerv1.ErrorCode_ERROR_CODE_QUOTA_EXCEEDED, "%v", err)
}
