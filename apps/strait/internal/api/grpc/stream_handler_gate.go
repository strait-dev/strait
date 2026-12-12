package grpc

import (
	"sync"
	"time"
)

// streamHandlerGate serializes one stream's inbound message handlers against
// the stream's disconnect cleanup. A worker that sends its result and closes
// the stream at once ends the stream (and so starts cleanup) while the result
// handler is still writing; cleanup would requeue the run that the result
// completes. closeAndWait blocks until a running handler returns and makes
// every later message a no-op, so cleanup always sees the committed result.
//
// The gate also tracks the receive loop. The stream can end through the send
// loop or a listener before the receive loop has read a result that arrived
// ahead of the close; awaitRecvDone lets cleanup wait, for a bounded time, for
// the receive loop to read everything the transport still holds.
type streamHandlerGate struct {
	mu     sync.Mutex
	closed bool
	// unstored is set when a handler gave up on storing a task result.
	unstored bool

	doneInit sync.Once
	doneEnd  sync.Once
	done     chan struct{}
}

// run calls fn unless the gate is closed. It reports whether fn ran.
func (g *streamHandlerGate) run(fn func()) bool {
	if g == nil {
		fn()
		return true
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.closed {
		return false
	}
	fn()
	return true
}

// closeAndWait waits for the handler that is running, if any, and rejects all
// later ones.
func (g *streamHandlerGate) closeAndWait() {
	if g == nil {
		return
	}
	g.mu.Lock()
	g.closed = true
	g.mu.Unlock()
}

// markResultUnstored records that a result of this stream could not be stored.
// Call it from inside run.
func (g *streamHandlerGate) markResultUnstored() {
	if g != nil {
		g.unstored = true
	}
}

// resultUnstored reports whether a result could not be stored. It is settled
// once closeAndWait has returned.
func (g *streamHandlerGate) resultUnstored() bool {
	if g == nil {
		return false
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.unstored
}

func (g *streamHandlerGate) doneChan() chan struct{} {
	g.doneInit.Do(func() { g.done = make(chan struct{}) })
	return g.done
}

// markRecvDone records that the receive loop has returned. It is safe to call
// more than once.
func (g *streamHandlerGate) markRecvDone() {
	if g == nil {
		return
	}
	done := g.doneChan()
	g.doneEnd.Do(func() { close(done) })
}

// awaitRecvDone waits up to timeout for the receive loop to return and reports
// whether it did. A nil gate has no receive loop to wait for.
func (g *streamHandlerGate) awaitRecvDone(timeout time.Duration) bool {
	if g == nil {
		return true
	}
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case <-g.doneChan():
		return true
	case <-timer.C:
		return false
	}
}
