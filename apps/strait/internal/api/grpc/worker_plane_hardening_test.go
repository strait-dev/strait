package grpc

import (
	"context"
	"errors"
	"io"
	"testing"
	"time"

	workerv1 "strait/internal/api/grpc/proto/workerv1"
	"strait/internal/domain"
	"strait/internal/store"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/sourcegraph/conc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// stallingWorkerStream models a worker that stopped reading: Send blocks until
// the stream context ends.
type stallingWorkerStream struct {
	*unitWorkerStream
	started chan struct{}
}

func newStallingWorkerStream(ctx context.Context) *stallingWorkerStream {
	return &stallingWorkerStream{unitWorkerStream: newUnitWorkerStream(ctx), started: make(chan struct{}, 1)}
}

func (s *stallingWorkerStream) Send(*workerv1.ServerMessage) error {
	select {
	case s.started <- struct{}{}:
	default:
	}
	<-s.ctx.Done()
	return s.ctx.Err()
}

func heartbeatMessage() *workerv1.WorkerMessage {
	return &workerv1.WorkerMessage{Payload: &workerv1.WorkerMessage_Heartbeat{Heartbeat: &workerv1.Heartbeat{}}}
}

func logLineMessage(runID string) *workerv1.WorkerMessage {
	return &workerv1.WorkerMessage{Payload: &workerv1.WorkerMessage_LogLine{LogLine: &workerv1.LogLine{RunId: runID, Message: "line"}}}
}

func registrationMessage(workerID string, queues ...string) *workerv1.WorkerMessage {
	return &workerv1.WorkerMessage{Payload: &workerv1.WorkerMessage_Registration{
		Registration: &workerv1.WorkerRegistration{WorkerId: workerID, Queues: queues, SlotsTotal: 64, SlotsAvailable: 64},
	}}
}

type fakeClock struct{ now time.Time }

func (c *fakeClock) Now() time.Time          { return c.now }
func (c *fakeClock) Advance(d time.Duration) { c.now = c.now.Add(d) }

func TestWorkerPlaneHardening(t *testing.T) {
	t.Parallel()

	t.Run("WRK-010 an environment-scoped worker serves only its environment and a project-wide worker serves any", func(t *testing.T) {
		t.Parallel()

		registry := NewConnectionRegistry()
		sendCh := make(chan *workerv1.ServerMessage, 1)
		scoped := newConnectedWorkerFromRegistration(
			&workerv1.WorkerRegistration{WorkerId: "scoped", Queues: []string{"q"}, SlotsTotal: 4, SlotsAvailable: 4},
			&domain.APIKey{ID: "key-env", EnvironmentID: "env-a"}, "proj", sendCh)
		wide := newConnectedWorkerFromRegistration(
			&workerv1.WorkerRegistration{WorkerId: "wide", Queues: []string{"q"}, SlotsTotal: 4, SlotsAvailable: 4},
			&domain.APIKey{ID: "key-wide"}, "proj", sendCh)
		require.Equal(t, "env-a", scoped.EnvironmentID, "the worker carries the environment of its key")
		require.Empty(t, wide.EnvironmentID, "a project-wide key carries no environment")
		require.NoError(t, registry.Register(scoped))
		require.NoError(t, registry.Register(wide))

		// A call for env-b can only go to the project-wide worker, even though
		// the scoped worker has the same free credits.
		for range 4 {
			workerID, _, ok := registry.ReserveWorkerForQueue("proj", "q", "env-b")
			require.True(t, ok)
			assert.Equal(t, "wide", workerID)
		}
		_, _, ok := registry.ReserveWorkerForQueue("proj", "q", "env-b")
		assert.False(t, ok, "no worker is left for env-b once the project-wide credits are used")

		workerID, _, ok := registry.ReserveWorkerForQueue("proj", "q", "env-a")
		require.True(t, ok)
		assert.Equal(t, "scoped", workerID)
	})

	t.Run("WRK-014 a revoked key is never authorized past the cache window and a miss falls back to the store", func(t *testing.T) {
		t.Parallel()

		mr := miniredis.RunT(t)
		rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
		t.Cleanup(func() { _ = rdb.Close() })

		key := &domain.APIKey{ID: "key-1", ProjectID: "proj", Scopes: []string{domain.ScopeWorkersConnect}, CacheVersion: 1}
		lookups := 0
		fallback := apiKeyResolverFunc(func(context.Context, string) (*domain.APIKey, error) {
			lookups++
			cp := *key
			return &cp, nil
		})
		ttl := time.Minute
		resolver := newCachedAPIKeyResolver(rdb, ttl, fallback)

		got, err := resolver.LookupAPIKeyByHash(t.Context(), "hash-1")
		require.NoError(t, err)
		require.NoError(t, validateWorkerAPIKey(got))
		require.Equal(t, 1, lookups)

		// The key is revoked in the store. The cache invalidation that follows a
		// revoke deletes the entry, so the next lookup is a miss and the store
		// answers with the revoked key.
		revokedAt := time.Now()
		key.RevokedAt = &revokedAt
		key.CacheVersion = 2
		require.NoError(t, rdb.Del(t.Context(), "strait:cache:"+grpcAPIKeyAuthCacheNamespace+":hash-1").Err())
		got, err = resolver.LookupAPIKeyByHash(t.Context(), "hash-1")
		require.NoError(t, err)
		require.Equal(t, 2, lookups, "a miss falls back to the store")
		revokeErr := validateWorkerAPIKey(got)
		require.Error(t, revokeErr)
		assert.Equal(t, codes.Unauthenticated, status.Code(revokeErr))

		// Without an invalidation the entry still expires with the cache window.
		key.RevokedAt = nil
		key.CacheVersion = 3
		_, err = resolver.LookupAPIKeyByHash(t.Context(), "hash-2")
		require.NoError(t, err)
		revokedAt = time.Now()
		key.RevokedAt = &revokedAt
		key.CacheVersion = 4
		mr.FastForward(2 * ttl)
		got, err = resolver.LookupAPIKeyByHash(t.Context(), "hash-2")
		require.NoError(t, err)
		require.Error(t, validateWorkerAPIKey(got), "the revoked key is refused once the window passed")

		raw, err := rdb.Get(t.Context(), "strait:cache:"+grpcAPIKeyAuthCacheNamespace+":hash-2").Bytes()
		require.NoError(t, err)
		assert.NotContains(t, string(raw), "RotationWebhookSecret", "the cached entry holds no secret fields")
	})

	t.Run("WRK-017 a second registration on an open stream is ignored and changes no state", func(t *testing.T) {
		t.Parallel()

		registry := NewConnectionRegistry()
		cw := makeWorker("w1", "proj", "key-1", []string{"orig"}, 4)
		require.NoError(t, registry.Register(cw))
		before := registry.Snapshot()

		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		stream := newUnitWorkerStream(ctx)
		streamErr := make(chan error, 2)
		var wg conc.WaitGroup
		svc := &workerService{registry: registry}
		svc.startWorkerRecvLoop(ctx, &streamHandlerGate{}, &wg, streamErr, stream, "w1", "proj", "")
		// Many repeats: an ignored message never counts toward the abuse limit.
		for range 3 * maxMalformedMessagesPerWindow {
			stream.recvCh <- registrationMessage("w1", "hijacked", "other")
		}
		close(stream.recvCh)

		require.ErrorIs(t, requireLoopErr(t, streamErr), io.EOF, "the stream stayed open until the client closed it")
		wg.Wait()
		after := registry.Snapshot()
		require.Len(t, after, 1)
		assert.Equal(t, before[0].Queues, after[0].Queues)
		assert.Equal(t, before[0].SlotsAvailable, after[0].SlotsAvailable)
		assert.Equal(t, before[0].SlotsTotal, after[0].SlotsTotal)
	})

	t.Run("WRK-018 an auth store outage refuses the worker with a retryable status and half-registers nothing", func(t *testing.T) {
		t.Parallel()

		registry := NewConnectionRegistry()
		limiter := &fakeGRPCAuthLimiter{}
		svc := &workerService{
			registry:    registry,
			authLimiter: limiter,
			apiKeyResolver: apiKeyResolverFunc(func(context.Context, string) (*domain.APIKey, error) {
				return nil, errors.New("connection refused")
			}),
		}
		ctx := metadata.NewIncomingContext(t.Context(), metadata.Pairs("authorization", "Bearer strait_abcdef0123456789"))
		stream := newUnitWorkerStream(ctx)

		err := svc.StreamTasks(stream)
		require.Error(t, err)
		assert.Equal(t, codes.Unavailable, status.Code(err), "an outage is retryable, never a permanent refusal")
		assert.Empty(t, registry.Snapshot(), "no half-registered worker")
		assert.Empty(t, limiter.failures, "an outage is not a failed credential")
		registry.mu.RLock()
		assert.Empty(t, registry.pendingByProject, "no pending stream reservation leaks")
		registry.mu.RUnlock()

		// A key the store does not know stays a permanent, uniform refusal and
		// does count toward the address limit.
		svc.apiKeyResolver = apiKeyResolverFunc(func(context.Context, string) (*domain.APIKey, error) {
			return nil, store.ErrAPIKeyNotFound
		})
		err = svc.StreamTasks(newUnitWorkerStream(ctx))
		assert.Equal(t, codes.Unauthenticated, status.Code(err))
		assert.Len(t, limiter.failures, 1)
	})

	t.Run("WRK-035 a malformed message keeps the stream open and repeated abuse closes it", func(t *testing.T) {
		t.Parallel()

		clock := &fakeClock{now: time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC)}
		guard := newWorkerStreamGuardWithClock(nil, clock.Now)
		bad := &workerv1.WorkerMessage{} // unset oneof

		for i := 1; i < maxMalformedMessagesPerWindow; i++ {
			handle, err := guard.admit(t.Context(), "w1", bad)
			require.NoError(t, err, "malformed message %d keeps the stream open", i)
			require.False(t, handle)
		}
		handle, err := guard.admit(t.Context(), "w1", bad)
		require.False(t, handle)
		require.ErrorIs(t, err, errTooManyMalformedMessages)
		assert.Equal(t, codes.InvalidArgument, status.Code(err), "the close carries a typed protocol code")
		assert.Equal(t, "malformed_messages", streamDisconnectReason(err))

		// Malformed messages spread over more than the window never accumulate.
		slow := newWorkerStreamGuardWithClock(nil, clock.Now)
		for range 3 * maxMalformedMessagesPerWindow {
			clock.Advance(malformedMessageWindow/2 + time.Second)
			_, err := slow.admit(t.Context(), "w1", bad)
			require.NoError(t, err)
		}

		// A bad field value is the same kind of refusal as an unset payload.
		noRun := &workerv1.WorkerMessage{Payload: &workerv1.WorkerMessage_LogLine{LogLine: &workerv1.LogLine{}}}
		fields := newWorkerStreamGuardWithClock(nil, clock.Now)
		for range maxMalformedMessagesPerWindow - 1 {
			_, err := fields.admit(t.Context(), "w1", noRun)
			require.NoError(t, err)
		}
		_, err = fields.admit(t.Context(), "w1", noRun)
		require.ErrorIs(t, err, errTooManyMalformedMessages)

		// The same rule in the receive loop: five bad messages end the stream.
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		stream := newUnitWorkerStream(ctx)
		streamErr := make(chan error, 2)
		var wg conc.WaitGroup
		svc := &workerService{registry: NewConnectionRegistry()}
		svc.startWorkerRecvLoop(ctx, &streamHandlerGate{}, &wg, streamErr, stream, "w1", "proj", "")
		for range maxMalformedMessagesPerWindow {
			stream.recvCh <- &workerv1.WorkerMessage{}
		}
		loopErr := requireLoopErr(t, streamErr)
		require.ErrorIs(t, loopErr, errTooManyMalformedMessages)
		wg.Wait()
	})

	t.Run("WRK-060 a worker that stops reading is closed after the stall time with a full send buffer", func(t *testing.T) {
		t.Parallel()

		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		stream := newStallingWorkerStream(ctx)
		sendCh := make(chan *workerv1.ServerMessage, 2)
		streamErr := make(chan error, 4)
		var wg conc.WaitGroup

		startWorkerSendLoop(ctx, &wg, streamErr, sendCh, stream, withSendStallTimeout(60*time.Millisecond))
		msg := &workerv1.ServerMessage{}
		sendCh <- msg
		<-stream.started // the first message is now blocked inside Send
		sendCh <- msg
		sendCh <- msg // buffer full: two queued behind the blocked send

		err := requireLoopErr(t, streamErr)
		require.ErrorIs(t, err, errWorkerSendStalled)
		assert.Equal(t, codes.DeadlineExceeded, status.Code(err))
		assert.Equal(t, "stalled", streamDisconnectReason(err))
		cancel()
		wg.Wait()
	})

	t.Run("WRK-060 a slow reader with room left in the send buffer is not closed", func(t *testing.T) {
		t.Parallel()

		ctx, cancel := context.WithCancel(t.Context())
		stream := newStallingWorkerStream(ctx)
		sendCh := make(chan *workerv1.ServerMessage, 8)
		streamErr := make(chan error, 4)
		var wg conc.WaitGroup

		startWorkerSendLoop(ctx, &wg, streamErr, sendCh, stream, withSendStallTimeout(40*time.Millisecond))
		sendCh <- &workerv1.ServerMessage{}
		<-stream.started
		select {
		case err := <-streamErr:
			require.Failf(t, "stream closed", "a stall with room in the buffer must not close the stream: %v", err)
		case <-time.After(250 * time.Millisecond):
		}
		cancel()
		wg.Wait()
	})

	t.Run("WRK-062 a flood from one stream is limited and other streams are unaffected", func(t *testing.T) {
		t.Parallel()

		clock := &fakeClock{now: time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC)}
		flooder := newWorkerStreamGuardWithClock(nil, clock.Now)
		neighbour := newWorkerStreamGuardWithClock(nil, clock.Now)

		accepted := 0
		for range 10 * workerLogLinesBurst {
			handle, err := flooder.admit(t.Context(), "flooder", logLineMessage("run-1"))
			require.NoError(t, err)
			if handle {
				accepted++
			}
		}
		assert.Equal(t, workerLogLinesBurst, accepted, "only the burst passes at one instant; the rest is dropped")

		handle, err := neighbour.admit(t.Context(), "neighbour", logLineMessage("run-2"))
		require.NoError(t, err)
		assert.True(t, handle, "another worker's stream has its own bucket")

		clock.Advance(time.Second)
		refilled := 0
		for range 2 * workerLogLinesPerSecond {
			if handle, _ := flooder.admit(t.Context(), "flooder", logLineMessage("run-1")); handle {
				refilled++
			}
		}
		assert.InDelta(t, workerLogLinesPerSecond, refilled, 2, "the bucket refills at the stream rate")

		// Results and heartbeats are throttled, never dropped: the wait is
		// bounded by the stream rate and every message is still handled.
		results := newWorkerStreamGuardWithClock(nil, clock.Now)
		start := time.Now()
		for range workerMessagesBurst + 50 {
			handle, err := results.admit(t.Context(), "w1", heartbeatMessage())
			require.NoError(t, err)
			require.True(t, handle, "a control message is delayed, not lost")
		}
		assert.Less(t, time.Since(start), 2*time.Second)
		bucket := newMessageBucket(10, 2, clock.now)
		assert.Zero(t, bucket.reserve(clock.now))
		assert.Zero(t, bucket.reserve(clock.now))
		assert.InDelta(t, 100*time.Millisecond, bucket.reserve(clock.now), float64(time.Millisecond), "the third message waits one token interval")
	})

	t.Run("WRK-069 a heartbeat from a revoked or replaced stream is not honored and a draining worker keeps heartbeating", func(t *testing.T) {
		t.Parallel()

		registry := NewConnectionRegistry()
		cw := makeWorker("w1", "proj", "key-1", []string{"q"}, 4)
		require.NoError(t, registry.Register(cw))
		guard := newWorkerStreamGuard(cw.revokeCh)

		handle, err := guard.admit(t.Context(), "w1", heartbeatMessage())
		require.NoError(t, err)
		assert.True(t, handle, "an active worker's heartbeat is honored")

		registry.MarkDraining("w1")
		handle, err = guard.admit(t.Context(), "w1", heartbeatMessage())
		require.NoError(t, err)
		assert.True(t, handle, "a draining worker keeps heartbeating until it closes")

		registry.CloseByAPIKey("key-1")
		handle, err = guard.admit(t.Context(), "w1", heartbeatMessage())
		require.NoError(t, err, "a late heartbeat is dropped without closing or counting as abuse")
		assert.False(t, handle, "a heartbeat after revocation renews nothing")

		// Results are still recorded after revocation: they are not a liveness claim.
		handle, err = guard.admit(t.Context(), "w1", resultMessage(&workerv1.TaskResult{RunId: "r", AssignmentId: "a", Attempt: 1}))
		require.NoError(t, err)
		assert.True(t, handle)
	})

	t.Run("WRK-092 a cancel that cannot be queued is retried and then closes the stream", func(t *testing.T) {
		t.Parallel()

		registry := NewConnectionRegistry()
		sendCh := make(chan *workerv1.ServerMessage, 1)
		cw := &ConnectedWorker{
			WorkerID: "w1", ProjectID: "proj", APIKeyID: "key-1", Queues: []string{"q"},
			SlotsTotal: 4, SlotsAvailable: 4, Status: "active", SendCh: sendCh,
			revokeCh: make(chan struct{}), abortCh: make(chan struct{}),
		}
		require.NoError(t, registry.Register(cw))
		d := &WorkerDispatcher{registry: registry, cancelEnqueueTimeout: 400 * time.Millisecond}

		// Room appears while the cancel waits: it is queued, not dropped.
		sendCh <- &workerv1.ServerMessage{}
		go func() {
			time.Sleep(40 * time.Millisecond)
			<-sendCh
		}()
		assert.True(t, d.sendCancel(sendCh, "run-1", cancelReasonStopped), "the cancel waits for room")
		got := <-sendCh
		require.IsType(t, &workerv1.ServerMessage_CancelTask{}, got.Payload)

		// The queue never drains: the cancel reports failure and the dispatcher
		// closes the stream with a typed reason instead of losing it.
		sendCh <- &workerv1.ServerMessage{}
		d.cancelEnqueueTimeout = 30 * time.Millisecond
		require.False(t, d.sendCancel(sendCh, "run-2", cancelReasonStopped))
		require.True(t, registry.AbortStream("proj", "w1", errCancelUndeliverable))
		assert.False(t, registry.AbortStream("proj", "missing", errCancelUndeliverable))

		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		streamErr := make(chan error, 2)
		var wg conc.WaitGroup
		startWorkerSendLoop(ctx, &wg, streamErr, make(chan *workerv1.ServerMessage), newUnitWorkerStream(ctx),
			withSendAbort(cw.abortCh, cw.abortReason))
		err := requireLoopErr(t, streamErr)
		require.ErrorIs(t, err, errCancelUndeliverable)
		assert.Equal(t, codes.Unavailable, status.Code(err))
		assert.Equal(t, "cancel_undeliverable", streamDisconnectReason(err))
		cancel()
		wg.Wait()
	})

	t.Run("WRK-092 a dispatch canceled with a full worker queue closes that worker's stream and returns its credit", func(t *testing.T) {
		t.Parallel()

		registry := NewConnectionRegistry()
		sendCh := make(chan *workerv1.ServerMessage, 1)
		require.NoError(t, registry.Register(&ConnectedWorker{
			WorkerID: "w1", ProjectID: "proj-a", APIKeyID: "key-1", Queues: []string{"q"},
			SlotsTotal: 4, SlotsAvailable: 4, Status: "active", SendCh: sendCh,
			revokeCh: make(chan struct{}), abortCh: make(chan struct{}),
		}))
		queries := newFakeWorkerDispatchQueries()
		d := &WorkerDispatcher{
			jwtSigningKey: "test-jwt-key",
			registry:      registry, queries: queries, resultChannels: NewResultChannelRegistry(),
			cancelEnqueueTimeout: 30 * time.Millisecond,
		}

		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan error, 1)
		go func() {
			_, err := d.WorkerDispatch(ctx, &domain.JobRun{ID: "run-1", ProjectID: "proj-a", JobID: "job-1"},
				&domain.Job{ID: "job-1", Queue: "q", Slug: "j", TimeoutSecs: 30})
			done <- err
		}()
		require.Eventually(t, func() bool { return len(sendCh) == 1 }, time.Second, 5*time.Millisecond, "the assignment fills the queue")
		cancel() // the run is canceled while the worker never drains its queue

		select {
		case err := <-done:
			require.ErrorIs(t, err, context.Canceled)
		case <-time.After(2 * time.Second):
			require.FailNow(t, "dispatch did not return")
		}
		w := registry.workers[workerRegistryKey("proj-a", "w1")]
		select {
		case <-w.abortCh:
		default:
			require.FailNow(t, "the worker's stream was not closed after the cancel could not be queued")
		}
		assert.Equal(t, errCancelUndeliverable, w.abortReason())
		assert.EqualValues(t, 4, registry.Snapshot()[0].SlotsAvailable, "the credit is returned")
		require.Len(t, queries.snapshotStatusUpdates(), 1)
		assert.Equal(t, domain.WorkerTaskStatusFailed, queries.snapshotStatusUpdates()[0].status, "the task is closed before the cancel is sent")
	})

	t.Run("WRK-067 a worker whose last message is older than the cutoff is aborted and a recent one is not", func(t *testing.T) {
		t.Parallel()

		registry := NewConnectionRegistry()
		silent := makeWorker("silent", "proj", "key-1", []string{"q"}, 2)
		chatty := makeWorker("chatty", "proj", "key-1", []string{"q"}, 2)
		require.NoError(t, registry.Register(silent))
		require.NoError(t, registry.Register(chatty))

		silent.lastMessageAt.Store(time.Now().Add(-31 * time.Second).UnixNano())
		chatty.lastMessageAt.Store(time.Now().Add(-29 * time.Second).UnixNano())

		assert.Equal(t, 1, registry.AbortSilentStreams(time.Now().Add(-30*time.Second)))
		select {
		case <-silent.abortCh:
			require.ErrorIs(t, silent.abortReason(), errWorkerHeartbeatTimeout)
		default:
			require.FailNow(t, "the silent stream was not aborted")
		}
		select {
		case <-chatty.abortCh:
			require.FailNow(t, "a worker inside the window was aborted")
		default:
		}

		// A message on a stream renews its window.
		silent2 := makeWorker("silent2", "proj", "key-1", []string{"q"}, 2)
		require.NoError(t, registry.Register(silent2))
		silent2.lastMessageAt.Store(time.Now().Add(-time.Hour).UnixNano())
		newWorkerStreamGuardForWorker(silent2).touch()
		assert.Zero(t, registry.AbortSilentStreams(time.Now().Add(-30*time.Second)), "a stream that just sent a message is not silent")
	})

	t.Run("WRK-068 an idle silent worker leaves selection once its stream is aborted", func(t *testing.T) {
		t.Parallel()

		registry := NewConnectionRegistry()
		idle := makeWorker("idle", "proj", "key-1", []string{"q"}, 2)
		require.NoError(t, registry.Register(idle))
		_, _, ok := registry.ReserveWorkerForQueue("proj", "q", "")
		require.True(t, ok)
		registry.IncrementProjectSlots("proj", "idle")

		idle.lastMessageAt.Store(time.Now().Add(-time.Minute).UnixNano())
		require.Equal(t, 1, registry.AbortSilentStreams(time.Now().Add(-30*time.Second)))
		require.ErrorIs(t, idle.abortReason(), errWorkerHeartbeatTimeout)
		assert.Equal(t, "heartbeat_timeout", streamDisconnectReason(idle.abortReason()))

		// The aborted stream's cleanup deregisters the worker, which removes it
		// from selection.
		require.True(t, registry.Deregister("idle", idle.regToken))
		_, _, ok = registry.ReserveWorkerForQueue("proj", "q", "")
		assert.False(t, ok, "a stale worker takes no new work")
	})

	t.Run("WRK-130 two projects with the same worker id never see each other's dispatch or abort", func(t *testing.T) {
		t.Parallel()

		registry := NewConnectionRegistry()
		a := makeWorker("shared-id", "proj-a", "key-a", []string{"q"}, 2)
		require.NoError(t, registry.Register(a))

		_, _, ok := registry.ReserveWorkerForQueue("proj-b", "q", "")
		assert.False(t, ok, "project B has no worker, so a dispatch for B finds none even though A has a free slot")

		b := makeWorker("shared-id", "proj-b", "key-b", []string{"q"}, 2)
		require.NoError(t, registry.Register(b))
		require.Len(t, registry.Snapshot(), 2, "the same id in two projects is two registrations")

		id, sendCh, ok := registry.ReserveWorkerForQueue("proj-a", "q", "")
		require.True(t, ok)
		assert.Equal(t, "shared-id", id)
		sendCh <- &workerv1.ServerMessage{}
		assert.Len(t, a.SendCh, 1, "A's dispatch lands on A's channel")
		assert.Empty(t, b.SendCh, "and never on B's")
		assert.EqualValues(t, 1, a.SlotsAvailable)
		assert.EqualValues(t, 2, b.SlotsAvailable, "B's credits are untouched")

		require.True(t, registry.AbortStream("proj-b", "shared-id", errCancelUndeliverable))
		select {
		case <-b.abortCh:
		default:
			require.FailNow(t, "B was not aborted")
		}
		select {
		case <-a.abortCh:
			require.FailNow(t, "an abort for project B reached project A")
		default:
		}
		assert.False(t, registry.AbortStream("proj-c", "shared-id", errCancelUndeliverable), "a project with no such worker aborts nothing")
	})

	t.Run("WRK-161 a panic in one message handler leaves the stream and other workers up", func(t *testing.T) {
		t.Parallel()

		registry := NewConnectionRegistry()
		require.NoError(t, registry.Register(makeWorker("victim", "proj", "key-1", []string{"q"}, 4)))
		require.NoError(t, registry.Register(makeWorker("bystander", "proj", "key-2", []string{"q"}, 4)))

		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		stream := newUnitWorkerStream(ctx)
		streamErr := make(chan error, 2)
		var wg conc.WaitGroup
		// A service with no store: the log line handler dereferences it and panics.
		svc := &workerService{registry: registry}
		svc.startWorkerRecvLoop(ctx, &streamHandlerGate{}, &wg, streamErr, stream, "victim", "proj", "")

		delivered := make(chan struct{})
		go func() {
			defer close(delivered)
			for range 3 {
				stream.recvCh <- logLineMessage("run-1") // each one panics in its handler
			}
			close(stream.recvCh)
		}()
		select {
		case <-delivered:
		case <-time.After(2 * time.Second):
			require.FailNow(t, "the loop stopped reading after a handler panic")
		}

		require.ErrorIs(t, requireLoopErr(t, streamErr), io.EOF, "the stream ended only because the client closed it")
		wg.Wait()
		assert.Len(t, registry.Snapshot(), 2, "no registry entry was touched")
	})
}
