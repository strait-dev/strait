package workers

import (
	"context"
	"errors"
	"io"
	"net"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"strait/internal/domain"
	workerv1 "strait/internal/workers/proto/workerv1"
)

// scriptedStream hands out its messages as fast as they are read.
type scriptedStream struct {
	grpc.ServerStream

	ctx  context.Context //nolint:containedctx // grpc.ServerStream hands out its context through a method.
	next func() *workerv1.WorkerMessage
}

func (s *scriptedStream) Context() context.Context { return s.ctx }

func (s *scriptedStream) RecvMsg(m any) error {
	msg := s.next()
	if msg == nil {
		return io.EOF
	}
	proto.Merge(m.(*workerv1.WorkerMessage), msg)
	return nil
}

func limitedStreamOf(ctx context.Context, perSecond func() int64, msg *workerv1.WorkerMessage) *limitedStream {
	s := newLimitedStream(&scriptedStream{ctx: ctx, next: func() *workerv1.WorkerMessage { return msg }}, time.Now)
	limitMessages(s.Context(), "proj-1", perSecond)
	return s
}

// receive reads n messages and returns how long that took.
func receive(t *testing.T, s grpc.ServerStream, n int) time.Duration {
	t.Helper()
	start := time.Now()
	for range n {
		require.NoError(t, s.RecvMsg(&workerv1.WorkerMessage{}))
	}
	return time.Since(start)
}

func perSecond(rate int64) func() int64 { return func() int64 { return rate } }

func toolCatalogMessage() *workerv1.WorkerMessage {
	return &workerv1.WorkerMessage{Payload: &workerv1.WorkerMessage_ToolCatalog{ToolCatalog: &workerv1.ToolCatalog{}}}
}

func TestStreamMessageLimit(t *testing.T) {
	t.Parallel()

	for name, c := range map[string]struct {
		limit func() int64
		msg   *workerv1.WorkerMessage
		reads int
		takes time.Duration
	}{
		"at the default burst":                       {nil, logLineMessage("run-1"), 400, 0},
		"one over the default burst waits a turn":    {nil, logLineMessage("run-1"), 401, 5 * time.Millisecond},
		"a second over the default takes a second":   {nil, logLineMessage("run-1"), 600, time.Second},
		"tool messages count too":                    {nil, toolCatalogMessage(), 600, time.Second},
		"at a configured burst":                      {perSecond(10), logLineMessage("run-1"), 20, 0},
		"one over a configured burst waits a turn":   {perSecond(10), logLineMessage("run-1"), 21, 100 * time.Millisecond},
		"the smallest limit still lets messages in":  {perSecond(1), logLineMessage("run-1"), 3, time.Second},
		"no limit never waits":                       {perSecond(0), logLineMessage("run-1"), 10_000, 0},
		"heartbeats are never counted":               {perSecond(1), heartbeatMessage(), 10_000, 0},
		"results are never counted":                  {perSecond(1), resultMessage(&workerv1.TaskResult{RunId: "r", AssignmentId: "a", Attempt: 1}), 10_000, 0},
		"acks are left to the guard of the gateway":  {perSecond(1), &workerv1.WorkerMessage{Payload: &workerv1.WorkerMessage_Ack{Ack: &workerv1.Acknowledged{Id: "a"}}}, 10_000, 0},
		"a message that is not known is not counted": {perSecond(1), &workerv1.WorkerMessage{}, 10_000, 0},
	} {
		t.Run("WRK-048 "+name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				took := receive(t, limitedStreamOf(t.Context(), c.limit, c.msg), c.reads)
				assert.InDelta(t, c.takes, took, float64(time.Millisecond))
			})
		})
	}

	t.Run("WRK-048 a heartbeat and a result return at once on a stream that is over its limit", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			var msg *workerv1.WorkerMessage
			s := newLimitedStream(&scriptedStream{ctx: t.Context(), next: func() *workerv1.WorkerMessage { return msg }}, time.Now)
			msg = logLineMessage("run-1")
			receive(t, s, 450)
			for _, next := range []*workerv1.WorkerMessage{heartbeatMessage(), resultMessage(&workerv1.TaskResult{RunId: "r"})} {
				msg = next
				assert.Zero(t, receive(t, s, 100))
			}
		})
	})

	t.Run("WRK-048 the streams of two projects have buckets of their own", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			flooded := limitedStreamOf(t.Context(), perSecond(1), logLineMessage("run-1"))
			receive(t, flooded, 5)
			assert.Zero(t, receive(t, limitedStreamOf(t.Context(), perSecond(1), logLineMessage("run-2")), 2))
		})
	})

	t.Run("WRK-048 an open stream follows a change of its limit", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			rate := int64(10)
			s := limitedStreamOf(t.Context(), func() int64 { return rate }, logLineMessage("run-1"))
			assert.InDelta(t, time.Second, receive(t, s, 30), float64(time.Millisecond))
			rate = 100
			assert.InDelta(t, time.Second, receive(t, s, 100), float64(time.Millisecond), "a raise gives no burst it did not save up")
			rate = 1
			assert.InDelta(t, 5*time.Second, receive(t, s, 5), float64(2*time.Millisecond))
			rate = 0
			assert.Zero(t, receive(t, s, 10_000))
		})
	})

	t.Run("WRK-048 a stream that ends while a read waits stops waiting", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 1500*time.Millisecond)
			defer cancel()
			s := limitedStreamOf(ctx, perSecond(1), logLineMessage("run-1"))
			receive(t, s, 3)
			start := time.Now()
			err := s.RecvMsg(&workerv1.WorkerMessage{})
			assert.Equal(t, codes.DeadlineExceeded, status.Code(err))
			assert.Equal(t, 500*time.Millisecond, time.Since(start))
		})
	})

	t.Run("WRK-048 a read that fails is passed on", func(t *testing.T) {
		t.Parallel()
		s := newLimitedStream(&scriptedStream{ctx: t.Context(), next: func() *workerv1.WorkerMessage { return nil }}, time.Now)
		require.ErrorIs(t, s.RecvMsg(&workerv1.WorkerMessage{}), io.EOF)
	})
}

// failingConnectionLimit refuses every stream with err.
type failingConnectionLimit struct{ err error }

func (l failingConnectionLimit) ReserveConnection(context.Context, domain.WorkerConnectionRef, time.Duration) (domain.WorkerConnection, error) {
	return domain.WorkerConnection{}, l.err
}

func (failingConnectionLimit) RenewConnections(_ context.Context, refs []domain.WorkerConnectionRef, _ time.Duration) []error {
	return make([]error, len(refs))
}

func TestStreamConnectionRefusal(t *testing.T) {
	t.Parallel()
	connect := func(t *testing.T, limit ConnectionLimit) (metadata.MD, error) {
		t.Helper()
		addr, registry := startTransportServerWithLimit(t, testConfig(), limit)
		ctx := metadata.AppendToOutgoingContext(t.Context(), "authorization", "Bearer "+transportRawKey)
		stream, err := dialTransport(t, addr).StreamTasks(ctx)
		require.NoError(t, err)
		_, err = stream.Recv()
		assert.Empty(t, registry.Snapshot())
		return stream.Trailer(), err
	}

	t.Run("SDK-084 a stream over a limit gets the quota error and the rate limit trailers", func(t *testing.T) {
		t.Parallel()
		trailer, err := connect(t, failingConnectionLimit{err: &streamCapReached{limit: 100}})

		assert.Equal(t, codes.ResourceExhausted, status.Code(err))
		refusal := refusalOf(t, err)
		assert.Equal(t, workerv1.ErrorCode_ERROR_CODE_QUOTA_EXCEEDED, refusal.GetCode())
		assert.EqualValues(t, 10_000, refusal.GetRetryAfterMs())
		assert.Equal(t, []string{"100"}, trailer.Get("x-ratelimit-limit"))
		assert.Equal(t, []string{"0"}, trailer.Get("x-ratelimit-remaining"))
		assert.Equal(t, []string{"10"}, trailer.Get("retry-after"))
	})

	t.Run("SDK-084 a limit that could not be checked is not a quota error and does not say why", func(t *testing.T) {
		t.Parallel()
		trailer, err := connect(t, failingConnectionLimit{err: errors.New("dial redis.internal:6379")})

		assert.Equal(t, codes.Unavailable, status.Code(err))
		assert.Equal(t, workerv1.ErrorCode_ERROR_CODE_UNAVAILABLE, refusalOf(t, err).GetCode())
		assert.NotContains(t, err.Error(), "redis.internal")
		assert.Empty(t, trailer.Get("x-ratelimit-limit"))
	})
}

// A flood of streams that authenticate and say nothing must not open the gateway.
func TestStreamThatHasNotRegisteredHoldsAPlace(t *testing.T) {
	t.Parallel()

	t.Run("WRK-039 SEC-077 a half-open stream counts and gives its place back when it ends", func(t *testing.T) {
		t.Parallel()
		limit := newCappedConnectionLimit(map[string]int{"proj-transport": 1})
		addr, _ := startTransportServerWithLimit(t, testConfig(), limit)
		client := dialTransport(t, addr)
		authenticated := metadata.AppendToOutgoingContext(t.Context(), "authorization", "Bearer "+transportRawKey)
		silentCtx, leave := context.WithCancel(authenticated)
		defer leave()
		_, err := client.StreamTasks(silentCtx)
		require.NoError(t, err)
		require.Eventually(t, func() bool { return limit.liveCount("proj-transport") == 1 }, 5*time.Second, 5*time.Millisecond)

		second, err := client.StreamTasks(authenticated)
		require.NoError(t, err)
		_, err = second.Recv()
		assert.Equal(t, workerv1.ErrorCode_ERROR_CODE_QUOTA_EXCEEDED, refusalOf(t, err).GetCode())

		leave()
		assert.Eventually(t, func() bool { return limit.liveCount("proj-transport") == 0 }, 5*time.Second, 5*time.Millisecond)
	})
}

// floodSink receives one stream and keeps when its heartbeat and its result arrived.
type floodSink struct {
	workerv1.UnimplementedWorkerServiceServer

	arrived chan time.Time
	lines   int
}

func (s *floodSink) StreamTasks(stream workerv1.WorkerService_StreamTasksServer) error {
	for {
		msg, err := stream.Recv()
		if err != nil {
			return nil //nolint:nilerr // the client ended the stream
		}
		if msg.GetLogLine() != nil {
			s.lines++
		}
		if msg.GetHeartbeat() != nil || msg.GetTaskResult() != nil {
			s.arrived <- time.Now()
		}
	}
}

// A flood delays the stream and loses nothing: what the worker sends next arrives after the
// lines before it, at the pace of the limit.
func TestStreamMessageLimit_AFloodIsDelayedOverGRPC(t *testing.T) {
	t.Parallel()
	sink := &floodSink{arrived: make(chan time.Time, 2)}
	gs := grpc.NewServer(grpc.ChainStreamInterceptor(streamInterceptorChainWithMetadata(grpcSentryMetadata{})...))
	workerv1.RegisterWorkerServiceServer(gs, sink)
	ln, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = gs.Serve(ln)
	}()
	t.Cleanup(func() {
		gs.Stop()
		<-done
	})
	stream, err := dialTransport(t, ln.Addr().String()).StreamTasks(t.Context())
	require.NoError(t, err)

	started := time.Now()
	for range 500 {
		require.NoError(t, stream.Send(logLineMessage("run-1")))
	}
	require.NoError(t, stream.Send(heartbeatMessage()))
	heartbeat := (<-sink.arrived).Sub(started)
	require.NoError(t, stream.Send(resultMessage(&workerv1.TaskResult{RunId: "run-1"})))
	result := (<-sink.arrived).Sub(started)

	assert.GreaterOrEqual(t, heartbeat, 490*time.Millisecond, "100 lines over the burst wait for half a second")
	assert.Less(t, result-heartbeat, 400*time.Millisecond, "a result behind no line waits for none")
	assert.Equal(t, 500, sink.lines, "no line is lost")
}
