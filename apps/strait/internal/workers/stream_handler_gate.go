package workers

import (
	"sync"
	"sync/atomic"
	"time"
)

// streamHandlerGate holds one stream's disconnect cleanup back until the stream's
// inbound message handlers have returned. A worker that sends its result and closes
// the stream at once ends the stream (and so starts cleanup) while the result
// handler is still writing; cleanup would requeue the run that the result
// completes. closeAndWait blocks until the running handlers return and makes
// every later message a no-op, so cleanup always sees the committed result.
//
// The gate also tracks the receive loop. The stream can end through the send
// loop or a listener before the receive loop has read a result that arrived
// ahead of the close; awaitRecvDone lets cleanup wait, for a bounded time, for
// the receive loop to read everything the transport still holds.
type streamHandlerGate struct {
	// mu is read locked by each running handler, and locked to close the gate.
	mu     sync.RWMutex
	closed bool
	// unstored is set when a handler gave up on storing a task result.
	unstored atomic.Bool
	// waitingSince is the unix-nanosecond time since which the receive loop waits for the
	// transport, zero while it has a message.
	waitingSince atomic.Int64

	doneInit sync.Once
	doneEnd  sync.Once
	done     chan struct{}
}

// enter counts a handler as running unless the gate is closed, and reports whether
// it did. The handler ends with leave, on any goroutine.
func (g *streamHandlerGate) enter() bool {
	if g == nil {
		return true
	}
	g.mu.RLock()
	if g.closed {
		g.mu.RUnlock()
		return false
	}
	return true
}

func (g *streamHandlerGate) leave() {
	if g != nil {
		g.mu.RUnlock()
	}
}

// run calls fn unless the gate is closed. It reports whether fn ran.
func (g *streamHandlerGate) run(fn func()) bool {
	if !g.enter() {
		return false
	}
	defer g.leave()
	fn()
	return true
}

// closeAndWait waits for the handlers that are running and rejects all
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
// Call it while the handler runs.
func (g *streamHandlerGate) markResultUnstored() {
	if g != nil {
		g.unstored.Store(true)
	}
}

// resultUnstored reports whether a result could not be stored. It is settled
// once closeAndWait has returned.
func (g *streamHandlerGate) resultUnstored() bool {
	return g != nil && g.unstored.Load()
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

// receiving records whether the receive loop waits for the next message.
func (g *streamHandlerGate) receiving(waiting bool) {
	if g == nil {
		return
	}
	var since int64
	if waiting {
		since = time.Now().UnixNano()
	}
	g.waitingSince.Store(since)
}

// recvIdleLooks is how many times awaitRecvIdle looks within the quiet time.
const recvIdleLooks = 5

// awaitRecvIdle waits until the receive loop has found nothing to read for quiet, so that what the
// transport holds has been handed to a handler. It gives up after limit, which a worker that never
// stops sending reaches.
func (g *streamHandlerGate) awaitRecvIdle(quiet, limit time.Duration) {
	if g == nil {
		return
	}
	until := time.NewTimer(limit)
	defer until.Stop()
	look := time.NewTicker(max(quiet/recvIdleLooks, time.Millisecond))
	defer look.Stop()
	for {
		if since := g.waitingSince.Load(); since != 0 && time.Now().UnixNano()-since >= quiet.Nanoseconds() {
			return
		}
		select {
		case <-g.doneChan():
			return
		case <-until.C:
			return
		case <-look.C:
		}
	}
}
