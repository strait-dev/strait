package grpc

import (
	"context"
	"errors"
	"testing"
	"time"

	workerv1 "strait/internal/api/grpc/proto/workerv1"
	"strait/internal/pubsub"

	"github.com/sourcegraph/conc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// unreachableSubscribePublisher stands in for Redis being unreachable.
type unreachableSubscribePublisher struct{ noopPub }

func (unreachableSubscribePublisher) Subscribe(context.Context, string) (*pubsub.Subscription, error) {
	return nil, errors.New("dial tcp: connect: connection refused")
}

// closedPubSubSubscription is what a caller holds when its subscription ended
// without any message: the degraded publisher returns one with a nil error.
func closedPubSubSubscription(t *testing.T) *pubsub.Subscription {
	t.Helper()
	publisher := pubsub.NewResilientPublisher(unreachableSubscribePublisher{}, nil, 1)
	sub, err := publisher.Subscribe(t.Context(), "apikey:revoked:key-1")
	require.NoError(t, err)
	require.NotNil(t, sub)
	return sub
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
		var wg conc.WaitGroup

		service.listenForAPIKeyRevocation(ctx, &wg, streamErr, closedPubSubSubscription(t),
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
		var wg conc.WaitGroup

		service.listenForAPIKeyRevocation(t.Context(), &wg, streamErr, closedPubSubSubscription(t),
			worker, "key-1", "worker-1", "proj-1")
		assertStreamStaysOpen(t, streamErr)
		close(worker.revokeCh)

		require.ErrorIs(t, requireLoopErr(t, streamErr), errAPIKeyRevoked)
		wg.Wait()
	})

	t.Run("WRK-163 registration is not read as revoked", func(t *testing.T) {
		t.Parallel()

		stream := newUnitWorkerStream(t.Context())
		var wg conc.WaitGroup
		wg.Go(func() {
			time.Sleep(50 * time.Millisecond)
			stream.recvCh <- &workerv1.WorkerMessage{}
		})

		msg, err := recvWorkerRegistrationMessage(t.Context(), stream, closedPubSubSubscription(t), "key-1", time.Time{}, false)

		require.NoError(t, err)
		assert.NotNil(t, msg)
		wg.Wait()
	})

	t.Run("WRK-163 live stream is not read as force-disconnected", func(t *testing.T) {
		t.Parallel()

		ctx, cancel := context.WithCancel(t.Context())
		streamErr := make(chan error, 1)
		var wg conc.WaitGroup

		listenForWorkerForceDisconnect(ctx, &wg, streamErr, closedPubSubSubscription(t), "worker-1", "proj-1")

		assertStreamStaysOpen(t, streamErr)
		cancel()
		require.NoError(t, requireLoopErr(t, streamErr))
		wg.Wait()
	})
}
