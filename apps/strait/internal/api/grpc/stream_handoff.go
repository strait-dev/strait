package grpc

import (
	"sync"

	workerv1 "strait/internal/api/grpc/proto/workerv1"
)

// streamHandoff records which assignments one worker stream has started to
// send, and whether a reconnect has replaced the stream. claim and replace
// serialize, so once replaced is closed an assignment that was not sent never
// will be. A nil streamHandoff claims everything and is never replaced.
type streamHandoff struct {
	mu         sync.Mutex
	replaced   chan struct{}
	isReplaced bool
	claimed    map[string]struct{}
}

func newStreamHandoff() *streamHandoff {
	return &streamHandoff{replaced: make(chan struct{}), claimed: make(map[string]struct{})}
}

// claim reports whether the stream may send the message.
func (h *streamHandoff) claim(msg *workerv1.ServerMessage) bool {
	assignment := msg.GetTaskAssignment()
	if h == nil || assignment == nil {
		return true
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.isReplaced {
		return false
	}
	h.claimed[assignment.GetAssignmentId()] = struct{}{}
	return true
}

func (h *streamHandoff) replace() {
	if h == nil {
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.isReplaced {
		return
	}
	h.isReplaced = true
	close(h.replaced)
}

// replacedCh is closed when a reconnect replaces the stream.
func (h *streamHandoff) replacedCh() <-chan struct{} {
	if h == nil {
		return nil
	}
	return h.replaced
}

func (h *streamHandoff) sent(assignmentID string) bool {
	if h == nil {
		return true
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	_, ok := h.claimed[assignmentID]
	return ok
}

// forget drops an assignment whose dispatch has ended.
func (h *streamHandoff) forget(assignmentID string) {
	if h == nil {
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	delete(h.claimed, assignmentID)
}
