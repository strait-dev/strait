package workers

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/pubsub"
	"strait/internal/testutil/tasks"
	workerv1 "strait/internal/workers/proto/workerv1"
)

// closedPubSubSubscription is what a caller holds when its subscription ended
// without any message.
func closedPubSubSubscription(t *testing.T) *pubsub.Subscription {
	t.Helper()
	ch := make(chan []byte)
	close(ch)
	return pubsub.NewSubscription(ch, func() {})
}

func assertStreamStaysOpen(t *testing.T, streamErr <-chan error) {
	t.Helper()
	select {
	case err := <-streamErr:
		t.Fatalf("stream ended with %v although nothing revoked or disconnected it", err)
	case <-time.After(200 * time.Millisecond):
	}
}

// TestWRK163_ClosedSubscriptionIsNotAControlSignal covers the three listeners
// that close a worker stream when their control channel delivers.
func TestWRK163_ClosedSubscriptionIsNotAControlSignal(t *testing.T) {
	t.Parallel()

	t.Run("WRK-163 live stream is not read as revoked", func(t *testing.T) {
		t.Parallel()

		ctx, cancel := context.WithCancel(t.Context())
		registry := NewConnectionRegistry()
		sibling := &ConnectedWorker{
			WorkerID: "worker-2", ProjectID: "proj-1", APIKeyID: "key-1",
			Queues: []string{"default"}, SlotsTotal: 1, SlotsAvailable: 1, Status: "active",
			SendCh: make(chan *workerv1.ServerMessage, 1), revokeCh: make(chan struct{}),
		}
		require.NoError(t, registry.Register(sibling))
		service := &workerService{registry: registry}
		streamErr := make(chan error, 1)
		wg := tasks.New(t)

		service.listenForAPIKeyRevocation(ctx, wg, streamErr, closedPubSubSubscription(t),
			&ConnectedWorker{revokeCh: make(chan struct{})}, "key-1", "worker-1", "proj-1")

		assertStreamStaysOpen(t, streamErr)
		select {
		case <-sibling.revokeCh:
			t.Fatal("another stream of the same key was closed")
		default:
		}
		cancel()
		require.NoError(t, requireLoopErr(t, streamErr))
		wg.Wait()
	})

	t.Run("WRK-163 local revoke still closes after the subscription ends", func(t *testing.T) {
		t.Parallel()

		service := &workerService{registry: NewConnectionRegistry()}
		worker := &ConnectedWorker{revokeCh: make(chan struct{})}
		streamErr := make(chan error, 1)
		wg := tasks.New(t)

		service.listenForAPIKeyRevocation(t.Context(), wg, streamErr, closedPubSubSubscription(t),
			worker, "key-1", "worker-1", "proj-1")
		assertStreamStaysOpen(t, streamErr)
		close(worker.revokeCh)

		require.ErrorIs(t, requireLoopErr(t, streamErr), errAPIKeyRevoked)
		wg.Wait()
	})

	t.Run("WRK-163 registration is not read as revoked", func(t *testing.T) {
		t.Parallel()

		stream := newUnitWorkerStream(t.Context())
		wg := tasks.New(t)
		wg.Go(func() {
			time.Sleep(50 * time.Millisecond)
			stream.recvCh <- &workerv1.WorkerMessage{}
		})

		msg, err := recvWorkerRegistrationMessage(t.Context(), stream, closedPubSubSubscription(t), "key-1", time.Time{}, false, defaultRegistrationTimeout, nil)

		require.NoError(t, err)
		assert.NotNil(t, msg)
		wg.Wait()
	})

	t.Run("WRK-163 live stream is not read as force-disconnected", func(t *testing.T) {
		t.Parallel()

		ctx, cancel := context.WithCancel(t.Context())
		streamErr := make(chan error, 1)
		wg := tasks.New(t)

		cfg, _ := unitStreamLoops(ctx, "worker-1")
		svc := &workerService{pub: oneSubscription{sub: closedPubSubSubscription(t)}}
		wg.Go(func() { streamErr <- svc.runWorkerStreamLoops(cfg) })

		assertStreamStaysOpen(t, streamErr)
		cancel()
		if err := requireLoopErr(t, streamErr); err != nil {
			require.ErrorIs(t, err, context.Canceled)
		}
		wg.Wait()
	})
}
