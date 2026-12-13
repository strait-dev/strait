package workers

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestStreamHandlerGate(t *testing.T) {
	t.Parallel()

	t.Run("DUR-045 cleanup waits for the result handler that is still writing", func(t *testing.T) {
		t.Parallel()

		gate := &streamHandlerGate{}
		started := make(chan struct{})
		release := make(chan struct{})
		var finished atomic.Bool
		go gate.run(func() {
			close(started)
			<-release
			finished.Store(true)
		})
		<-started

		closed := make(chan struct{})
		go func() {
			gate.closeAndWait()
			close(closed)
		}()

		select {
		case <-closed:
			require.Fail(t, "closeAndWait returned while a handler was still running")
		case <-time.After(50 * time.Millisecond):
		}
		close(release)
		select {
		case <-closed:
		case <-time.After(5 * time.Second):
			require.Fail(t, "closeAndWait did not return after the handler finished")
		}
		assert.True(t, finished.Load(), "cleanup ran before the handler committed")
	})

	t.Run("DUR-045 a message that arrives after cleanup is dropped", func(t *testing.T) {
		t.Parallel()

		gate := &streamHandlerGate{}
		gate.closeAndWait()
		var ran atomic.Bool
		assert.False(t, gate.run(func() { ran.Store(true) }))
		assert.False(t, ran.Load())
	})
}

func TestStreamHandlerGateRecvDone(t *testing.T) {
	t.Parallel()

	t.Run("DUR-045 cleanup waits for the receive loop to return", func(t *testing.T) {
		t.Parallel()

		gate := &streamHandlerGate{}
		assert.False(t, gate.awaitRecvDone(20*time.Millisecond), "the wait returned while the receive loop was running")

		go func() {
			time.Sleep(30 * time.Millisecond)
			gate.markRecvDone()
		}()
		assert.True(t, gate.awaitRecvDone(5*time.Second), "the wait ended before the receive loop returned")
	})

	t.Run("DUR-045 marking the receive loop done twice is harmless", func(t *testing.T) {
		t.Parallel()

		gate := &streamHandlerGate{}
		gate.markRecvDone()
		gate.markRecvDone()
		assert.True(t, gate.awaitRecvDone(time.Second))
	})

	t.Run("DUR-045 a gate that was never created has nothing to wait for", func(t *testing.T) {
		t.Parallel()

		var gate *streamHandlerGate
		gate.markRecvDone()
		assert.True(t, gate.awaitRecvDone(time.Second))
	})
}

func TestWorkerStreamEndedByTransport(t *testing.T) {
	t.Parallel()

	live := context.Background()
	gone, cancel := context.WithCancel(context.Background())
	cancel()

	t.Run("DUR-045 a server-initiated close is not drained", func(t *testing.T) {
		t.Parallel()

		for _, err := range []error{
			errForceDisconnected, errAPIKeyRevoked, errAPIKeyExpired, errWorkerConnectionRenewalFailed,
			errWorkerSendStalled, errWorkerHeartbeatTimeout, errCancelUndeliverable, errTooManyMalformedMessages,
		} {
			assert.False(t, workerStreamEndedByTransport(gone, err), "%v", err)
		}
	})

	t.Run("DUR-045 a send failure or a cancelled stream is drained", func(t *testing.T) {
		t.Parallel()

		assert.True(t, workerStreamEndedByTransport(live, errors.New("send: broken pipe")))
		assert.True(t, workerStreamEndedByTransport(gone, nil))
	})

	t.Run("DUR-045 a clean end of a live stream is not drained", func(t *testing.T) {
		t.Parallel()

		assert.False(t, workerStreamEndedByTransport(live, nil))
	})
}
