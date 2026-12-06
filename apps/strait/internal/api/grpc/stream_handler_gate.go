package grpc

import "sync"

// streamHandlerGate serializes one stream's inbound message handlers against
// the stream's disconnect cleanup. A worker that sends its result and closes
// the stream at once ends the stream (and so starts cleanup) while the result
// handler is still writing; cleanup would requeue the run that the result
// completes. closeAndWait blocks until a running handler returns and makes
// every later message a no-op, so cleanup always sees the committed result.
type streamHandlerGate struct {
	mu     sync.Mutex
	closed bool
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
