package workers

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"strait/internal/pubsub"
	"strait/internal/testutil/tasks"
	workerv1 "strait/internal/workers/proto/workerv1"
)

const injectedPanic = "injected panic"

type panickingStream struct {
	*unitWorkerStream

	onSend, onRecv bool
}

func (s panickingStream) Send(msg *workerv1.ServerMessage) error {
	if s.onSend {
		panic(injectedPanic)
	}
	return s.unitWorkerStream.Send(msg)
}

func (s panickingStream) Recv() (*workerv1.WorkerMessage, error) {
	if s.onRecv {
		panic(injectedPanic)
	}
	return s.unitWorkerStream.Recv()
}

// runStreamLoops runs the loops of one worker stream until they end it. A stream
// that nothing ends is abandoned, so a failing test does not hang.
func runStreamLoops(t *testing.T, svc *workerService, cfg workerStreamLoopConfig, stream panickingStream, cancel context.CancelFunc) error {
	t.Helper()
	cfg.stream = stream
	done := make(chan error, 1)
	wg := tasks.New(t)
	defer wg.Wait()
	wg.Go(func() { done <- svc.runWorkerStreamLoops(cfg) })
	select {
	case err := <-done:
		return err
	case <-time.After(3 * time.Second):
		cancel()
		if err := <-done; err != nil {
			t.Logf("stream loops ended after cancel: %v", err)
		}
		require.Fail(t, "the panic did not end the stream")
		return nil
	}
}

func assertEndedByPanic(t *testing.T, err error) {
	t.Helper()
	assert.Equal(t, codes.Internal, status.Code(err), "error %v", err)
	assert.NotContains(t, status.Convert(err).Message(), injectedPanic, "the worker must not see the panic")
	assert.Equal(t, "panic", streamDisconnectReason(err))
}

// A panic in a goroutine of a worker stream ends that stream. One that is only
// collected by its WaitGroup leaves the stream open and half served: a dead
// revocation listener no longer revokes.
func TestWorkerStreamEndsWhenOneOfItsGoroutinesPanics(t *testing.T) {
	t.Parallel()

	setup := func(t *testing.T) (context.Context, context.CancelFunc, workerStreamLoopConfig) {
		t.Helper()
		ctx, cancel := context.WithCancel(t.Context())
		t.Cleanup(cancel)
		closeSub := true
		return ctx, cancel, workerStreamLoopConfig{
			loops:       newStreamLoops(ctx),
			handlerGate: &streamHandlerGate{},
			ctx:         ctx,
			registered: registeredWorkerStream{
				worker: &ConnectedWorker{revokeCh: make(chan struct{})},
				sendCh: make(chan *workerv1.ServerMessage, 1),
			},
			registration:                &workerv1.WorkerRegistration{WorkerId: "worker-1"},
			projectID:                   "proj-1",
			apiKeyID:                    "key-1",
			closeRevokeSubOnEarlyReturn: &closeSub,
			closeExpireSubOnEarlyReturn: &closeSub,
		}
	}

	t.Run("WRK-172 send loop", func(t *testing.T) {
		t.Parallel()
		ctx, cancel, cfg := setup(t)
		cfg.registered.sendCh <- &workerv1.ServerMessage{}

		err := runStreamLoops(t, &workerService{pub: noopPub{}}, cfg,
			panickingStream{unitWorkerStream: newUnitWorkerStream(ctx), onSend: true}, cancel)

		assertEndedByPanic(t, err)
	})

	t.Run("WRK-172 receive loop", func(t *testing.T) {
		t.Parallel()
		ctx, cancel, cfg := setup(t)

		err := runStreamLoops(t, &workerService{pub: noopPub{}}, cfg,
			panickingStream{unitWorkerStream: newUnitWorkerStream(ctx), onRecv: true}, cancel)

		assertEndedByPanic(t, err)
	})

	t.Run("WRK-172 revocation listener", func(t *testing.T) {
		t.Parallel()
		ctx, cancel, cfg := setup(t)
		revoked := make(chan []byte, 1)
		revoked <- []byte("revoked")
		cfg.revokeKeySub = pubsub.NewSubscription(revoked, func() {})

		// A service with no registry panics when the listener tells it.
		err := runStreamLoops(t, &workerService{pub: noopPub{}}, cfg,
			panickingStream{unitWorkerStream: newUnitWorkerStream(ctx)}, cancel)

		assertEndedByPanic(t, err)
	})

	t.Run("WRK-173 the listeners have ended when the loops return", func(t *testing.T) {
		t.Parallel()
		ctx, cancel, cfg := setup(t)
		var closed atomic.Bool
		cfg.revokeKeySub = pubsub.NewSubscription(make(chan []byte), func() {
			// Slow enough that a handler which does not wait gets ahead.
			time.Sleep(50 * time.Millisecond)
			closed.Store(true)
		})
		cfg.registered.sendCh <- &workerv1.ServerMessage{}

		err := runStreamLoops(t, &workerService{pub: noopPub{}}, cfg,
			panickingStream{unitWorkerStream: newUnitWorkerStream(ctx), onSend: true}, cancel)

		require.Error(t, err)
		assert.True(t, closed.Load(), "the revocation listener was still running")
	})
}

func TestWRK174_PanicWhileReadingTheRegistrationEndsTheStream(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	stream := panickingStream{unitWorkerStream: newUnitWorkerStream(ctx), onRecv: true}

	_, err := recvWorkerRegistrationMessage(ctx, stream, pubsub.NewSubscription(make(chan []byte), func() {}),
		"key-1", time.Time{}, false, defaultRegistrationTimeout, nil)

	require.NoError(t, ctx.Err(), "the panic did not end the wait for the registration")
	assert.Equal(t, codes.Internal, status.Code(err), "error %v", err)
}
