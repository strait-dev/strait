package workers

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/leonardomso/tick"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"

	"strait/internal/config"
	"strait/internal/testutil/tasks"
	workerv1 "strait/internal/workers/proto/workerv1"
)

// loopsEnd fails the test when a goroutine of loops still runs a while after its stream has ended.
func loopsEnd(t *testing.T, scope *tick.Scope) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	require.NoError(t, scope.Drain(ctx), "a goroutine outlived its stream")
}

// unitStreamLoops is what runWorkerStreamLoops needs for a stream over channels.
func unitStreamLoops(ctx context.Context, workerID string) (workerStreamLoopConfig, *unitWorkerStream) {
	var closeSub bool
	stream := newUnitWorkerStream(ctx)
	return workerStreamLoopConfig{
		loops: newStreamLoops(ctx), handlerGate: &streamHandlerGate{}, ctx: ctx, stream: stream,
		registered: registeredWorkerStream{
			worker: &ConnectedWorker{revokeCh: make(chan struct{})}, sendCh: make(chan *workerv1.ServerMessage, 1),
		},
		registration: &workerv1.WorkerRegistration{WorkerId: workerID}, projectID: "proj-1", apiKeyID: "key-1",
		closeRevokeSubOnEarlyReturn: &closeSub, closeExpireSubOnEarlyReturn: &closeSub,
	}, stream
}

func TestStreamLoops(t *testing.T) {
	t.Parallel()

	t.Run("WRK-273 a panic in one stream ends that stream and no other, and leaves no goroutine", func(t *testing.T) {
		t.Parallel()
		svc := &workerService{pub: noopPub{}}
		brokenCtx, endBroken := context.WithCancel(t.Context())
		defer endBroken()
		otherCtx, endOther := context.WithCancel(t.Context())
		defer endOther()
		broken, stream := unitStreamLoops(brokenCtx, "broken")
		broken.stream = panickingStream{unitWorkerStream: stream, onSend: true}
		other, otherStream := unitStreamLoops(otherCtx, "other")

		wg := tasks.New(t)
		ended := make(chan error, 1)
		wg.Go(func() { ended <- svc.runWorkerStreamLoops(other) })
		broken.registered.sendCh <- &workerv1.ServerMessage{}
		assertEndedByPanic(t, svc.runWorkerStreamLoops(broken))
		broken.loops.release(t.Context())
		endBroken() // the handler has returned
		loopsEnd(t, broken.loops.scope)

		msg := &workerv1.ServerMessage{}
		other.registered.sendCh <- msg
		assert.Same(t, msg, <-otherStream.sentCh, "the other stream still sends")
		assert.Empty(t, ended)
		endOther()
		wg.Wait()
		loopsEnd(t, other.loops.scope)
	})

	t.Run("WRK-274 an answer read after the stream has ended still gets its goroutine", func(t *testing.T) {
		t.Parallel()
		ctx, cancel := context.WithCancel(t.Context())
		loops := newStreamLoops(ctx)
		cancel()
		ran := make(chan struct{})
		loops.Go(func() { close(ran) })
		select {
		case <-ran:
		case <-time.After(5 * time.Second):
			require.Fail(t, "the gate of the stream would wait for this answer without end")
		}
		loopsEnd(t, loops.scope)
	})

	t.Run("WRK-273 the handler does not wait for a goroutine that blocks on the transport", func(t *testing.T) {
		t.Parallel()
		loops := newStreamLoops(t.Context())
		blocked := make(chan struct{})
		loops.Go(func() { <-blocked })
		started := time.Now()
		loops.release(t.Context())
		loops.release(t.Context())
		assert.Less(t, time.Since(started), time.Second)
		close(blocked)
		loopsEnd(t, loops.scope)
	})
}

func TestServerLoops(t *testing.T) {
	t.Parallel()

	t.Run("WRK-275 a loop that panics is reported at once, stops no other one, and fails the stop", func(t *testing.T) {
		t.Parallel()
		panicked := make(chan string, 1)
		hook := &tick.Hook{Panicked: func(_ context.Context, err *tick.PanicError) { panicked <- err.Task }}
		ctx, cancel := context.WithCancel(tick.WithHook(t.Context(), hook))
		defer cancel()
		loops := newServerLoops(ctx)
		other := make(chan struct{})
		loops.start("other", func() {
			<-ctx.Done()
			close(other)
		})
		loops.start("broken", func() { panic(injectedPanic) })
		assert.Equal(t, "broken", <-panicked)
		select {
		case <-other:
			require.Fail(t, "the panic stopped the other loop")
		case <-time.After(20 * time.Millisecond):
		}

		cancel()
		for range 2 {
			assert.PanicsWithError(t, `tick: task "broken" panicked: `+injectedPanic, func() { loops.wait(ctx) })
		}
		<-other
	})

	t.Run("WRK-276 the stream work stops, and may be stopped again", func(t *testing.T) {
		t.Parallel()
		srv, err := NewServer(testConfig(), nil, noopPub{})
		require.NoError(t, err)
		defer srv.gs.Stop()
		stop := srv.startStreamWork(t.Context())
		stop()
		stop()
	})
}

// memoryListener returns a listener and the option that dials it, without a socket.
func memoryListener() (net.Listener, grpc.DialOption) {
	listener := bufconn.Listen(1 << 16)
	return listener, grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return listener.DialContext(ctx) })
}

// busyStream is the handler of a stream whose worker never answers its call.
type busyStream struct {
	workerv1.UnimplementedWorkerServiceServer

	srv    *Server
	worker taskStream
	opened chan struct{}
	loops  chan *tick.Scope
}

func (s *busyStream) StreamTasks(stream workerv1.WorkerService_StreamTasksServer) error {
	if !s.srv.streams.enter() {
		return errGatewayDraining
	}
	defer s.srv.streams.leave()
	ctx := stream.Context()
	loops := newStreamLoops(ctx)
	defer loops.release(ctx)
	s.loops <- loops.scope
	var closeSub bool
	close(s.opened)
	return (&workerService{pub: noopPub{}, registry: s.srv.registry}).runWorkerStreamLoops(workerStreamLoopConfig{
		loops: loops, handlerGate: &streamHandlerGate{}, ctx: ctx, stream: stream,
		registered:   registeredWorkerStream{worker: s.worker.ConnectedWorker, sendCh: s.worker.sent},
		registration: &workerv1.WorkerRegistration{WorkerId: s.worker.WorkerID}, projectID: s.worker.ProjectID, apiKeyID: s.worker.APIKeyID,
		closeRevokeSubOnEarlyReturn: &closeSub, closeExpireSubOnEarlyReturn: &closeSub,
	})
}

func TestDrainAtItsDeadline(t *testing.T) {
	t.Parallel()

	t.Run("WRK-277 a stream whose call never ends is told, ended at the deadline, and holds up nothing", func(t *testing.T) {
		t.Parallel()
		const grace = 300 * time.Millisecond
		srv, worker := drainingServer(t, &scriptedDeliveries{})
		srv.delivery = nil
		srv.cfg = &config.Config{WorkerDrainTimeout: grace}
		_, err := srv.registry.reserveStream(taskProject, "default", "", "")
		require.NoError(t, err, "the call that never ends takes a slot")

		handler := &busyStream{srv: srv, worker: worker, opened: make(chan struct{}), loops: make(chan *tick.Scope, 1)}
		srv.gs = grpc.NewServer()
		workerv1.RegisterWorkerServiceServer(srv.gs, handler)
		listener, dial := memoryListener()
		wg := tasks.New(t)
		wg.Go(func() { _ = srv.gs.Serve(listener) })
		conn, err := grpc.NewClient("passthrough:///gateway", grpc.WithTransportCredentials(insecure.NewCredentials()), dial)
		require.NoError(t, err)
		defer func() { _ = conn.Close() }()
		client, err := workerv1.NewWorkerServiceClient(conn).StreamTasks(t.Context())
		require.NoError(t, err)
		<-handler.opened

		started := time.Now()
		srv.drain(t.Context())
		took := time.Since(started)
		assert.GreaterOrEqual(t, took, grace, "the call gets the whole grace")
		assert.Less(t, took, grace+connectionsEndTimeout)
		srv.drain(t.Context()) // a second stop finds nothing left to do

		msg, err := client.Recv()
		require.NoError(t, err)
		assert.NotNil(t, msg.GetDrain(), "the notice comes before the end")
		_, err = client.Recv()
		assert.Equal(t, workerv1.ErrorCode_ERROR_CODE_DRAINING, refusalOf(t, err).GetCode())
		loopsEnd(t, <-handler.loops)
		wg.Wait()
	})
}
