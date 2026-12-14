//go:build integration

package workers

import (
	"context"
	"testing"
	"time"

	"github.com/sourcegraph/conc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/store"
	"strait/internal/testutil"
	workerv1 "strait/internal/workers/proto/workerv1"
)

// startRegisteredStream registers a worker stream under apiKeyID and returns the
// channel StreamTasks reports its result on, once the registration ack arrived.
func startRegisteredStream(t *testing.T, ctx context.Context, wg *conc.WaitGroup, svc *workerService, rawKey, workerID string) (done chan error, cancel context.CancelFunc) {
	t.Helper()
	streamCtx, cancel := context.WithCancel(ctx)
	stream := newBlockingWorkerStream(streamCtx, rawKey)
	stream.recvCh <- &workerv1.WorkerMessage{
		Payload: &workerv1.WorkerMessage_Registration{
			Registration: &workerv1.WorkerRegistration{
				ProtocolVersion: testProtocolVersion, WorkerId: workerID, Name: "worker", Hostname: "host", SdkVersion: "1.0.0", SdkLanguage: "go",
				Queues: []string{"default"}, SlotsTotal: 1, SlotsAvailable: 1,
			},
		},
	}
	done = make(chan error, 1)
	wg.Go(func() { done <- svc.StreamTasks(stream) })

	select {
	case msg := <-stream.sentCh:
		require.NotNil(t, msg.GetAck(), "first server message must be the registration ack")
	case err := <-done:
		require.Failf(t, "StreamTasks returned before the ack", "%v", err)
	case <-time.After(5 * time.Second):
		require.Fail(t, "timed out waiting for the registration ack")
	}
	return done, cancel
}

func TestIntegration_ACC057_RotationAndRevokeCloseWorkerConnections(t *testing.T) {
	ctx := context.Background()
	env := cleanIntegrationEnv(t, ctx)
	q := store.New(env.DB.Pool)

	t.Run("ACC-057 a revoke notice on the API channel closes the registered worker stream at once", func(t *testing.T) {
		var wg conc.WaitGroup
		defer wg.Wait()
		var (
			apiKeyID = testutil.ID("key-acc057-revoke")
			rawKey   = "strait_acc057RevokeTestKey"
		)
		seedGRPCAPIKey(t, ctx, q, testutil.ID("proj-acc057-revoke"), apiKeyID, rawKey)
		pub := newTestRevocationPublisher()
		svc := &workerService{
			queries: q, pub: pub, registry: NewConnectionRegistry(),
			resultChannels: NewResultChannelRegistry(), connectionLimit: newLifecycleConnectionLimit(),
			tokenSigningKey: testTokenSigningKey,
		}
		done, cancel := startRegisteredStream(t, ctx, &wg, svc, rawKey, "worker-acc057-revoke")
		defer cancel()

		// This is the exact channel and payload handleRevokeAPIKey publishes.
		require.NoError(t, pub.Publish(ctx, "apikey:revoked:"+apiKeyID, []byte(apiKeyID)))

		select {
		case err := <-done:
			require.ErrorIs(t, err, errAPIKeyRevoked)
		case <-time.After(5 * time.Second):
			require.Fail(t, "the stream stayed open after the revoke notice")
		}
		assert.Empty(t, svc.registry.Snapshot(), "the revoked worker is deregistered")
	})

	t.Run("ACC-057 a rotation notice closes the registered worker stream at the grace deadline, not before", func(t *testing.T) {
		var wg conc.WaitGroup
		defer wg.Wait()
		var (
			apiKeyID = testutil.ID("key-acc057-grace")
			rawKey   = "strait_acc057GraceTestKey"
		)
		seedGRPCAPIKey(t, ctx, q, testutil.ID("proj-acc057-grace"), apiKeyID, rawKey)
		pub := newTestRevocationPublisher()
		svc := &workerService{
			queries: q, pub: pub, registry: NewConnectionRegistry(),
			resultChannels: NewResultChannelRegistry(), connectionLimit: newLifecycleConnectionLimit(),
			tokenSigningKey: testTokenSigningKey,
		}
		done, cancel := startRegisteredStream(t, ctx, &wg, svc, rawKey, "worker-acc057-grace")
		defer cancel()

		deadline := time.Now().Add(600 * time.Millisecond)
		// This is the channel and payload handleRotateAPIKey publishes: the grace end as RFC 3339.
		require.NoError(t, pub.Publish(ctx, "apikey:expires:"+apiKeyID, []byte(deadline.UTC().Format(time.RFC3339Nano))))

		select {
		case err := <-done:
			require.Failf(t, "the stream closed before the grace deadline", "%v after %v", err, time.Until(deadline))
		case <-time.After(300 * time.Millisecond):
		}
		assert.Len(t, svc.registry.Snapshot(), 1, "the old key keeps its connection inside the grace window")

		select {
		case err := <-done:
			require.ErrorIs(t, err, errAPIKeyExpired, "got %v", err)
		case <-time.After(5 * time.Second):
			require.Fail(t, "the stream stayed open after the grace deadline")
		}
		assert.Empty(t, svc.registry.Snapshot())
	})
}
