package grpc

import (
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
