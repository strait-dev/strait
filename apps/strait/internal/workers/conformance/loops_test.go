package conformance

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"testing"
	"time"

	"github.com/leonardomso/tick"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"

	"strait/internal/testutil/tasks"
	workerv1 "strait/internal/workers/proto/workerv1"
)

// oneCall is a gateway that sends every worker one call and then waits for its stream to end.
type oneCall struct {
	workerv1.UnimplementedWorkerServiceServer
}

func (oneCall) StreamTasks(stream workerv1.WorkerService_StreamTasksServer) error {
	for _, msg := range []*workerv1.ServerMessage{
		{Payload: &workerv1.ServerMessage_Connected{Connected: &workerv1.Connected{}}},
		{Payload: &workerv1.ServerMessage_TaskAssignment{TaskAssignment: &workerv1.TaskAssignment{AssignmentId: "a", RunId: "r", Attempt: 1}}},
	} {
		if err := stream.Send(msg); err != nil {
			return err
		}
	}
	<-stream.Context().Done()
	return nil
}

func serveOneCall(t *testing.T) (addr string) {
	t.Helper()
	listener, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	gs := grpc.NewServer()
	workerv1.RegisterWorkerServiceServer(gs, oneCall{})
	wg := tasks.New(t)
	wg.Go(func() { _ = gs.Serve(listener) })
	t.Cleanup(func() {
		gs.Stop()
		wg.Wait()
	})
	return listener.Addr().String()
}

func TestLoopsEnd(t *testing.T) {
	t.Parallel()

	t.Run("PROTO-048 a handler that panics fails its session by name", func(t *testing.T) {
		t.Parallel()
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		err := ReferenceWorker(ctx, Session{
			Addr: serveOneCall(t), HeartbeatEvery: time.Minute,
			Handle: func(context.Context, int, json.RawMessage) (Answer, error) { panic("handler bug") },
		})
		panicked, ok := errors.AsType[*tick.PanicError](err)
		require.True(t, ok, "error %v", err)
		assert.Equal(t, "handler bug", panicked.Value)
		require.NoError(t, ctx.Err())
	})

	t.Run("PROTO-048 the tap stops with a stream open, and may be stopped again", func(t *testing.T) {
		t.Parallel()
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		gateway, err := startTap(ctx, serveOneCall(t), newChecker(nil, bindings{}))
		require.NoError(t, err)
		called := make(chan struct{})
		wg := tasks.New(t)
		wg.Go(func() {
			assert.Error(t, ReferenceWorker(ctx, Session{
				Addr: gateway.addr, HeartbeatEvery: time.Minute,
				Handle: func(ctx context.Context, _ int, _ json.RawMessage) (Answer, error) {
					close(called)
					<-ctx.Done()
					return Answer{}, ctx.Err()
				},
			}))
		})
		<-called
		require.NoError(t, gateway.stop(ctx))
		require.NoError(t, gateway.stop(ctx))
		wg.Wait()
	})
}
