package workers

import (
	"sync"

	workerv1 "strait/internal/workers/proto/workerv1"
)

// streamHandoff records which assignments one worker stream has started to
// send, and whether a reconnect has replaced the stream. claim and replace
// serialize, so once replaced is closed an assignment that was not sent never
// will be. A nil streamHandoff claims everything and is never replaced.
type streamHandoff struct {
	mu         sync.Mutex
	replaced   chan struct{}
	isReplaced bool
	isLost     bool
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

// lose ends the stream while its worker is expected back. Unlike a disconnect
// it leaves the assignments open, and each dispatch gives its own back if the
// worker does not answer it in time.
func (h *streamHandoff) lose() {
	if h == nil {
		return
	}
	h.mu.Lock()
	h.isLost = true
	h.mu.Unlock()
	h.replace()
}

func (h *streamHandoff) lost() bool {
	if h == nil {
		return false
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.isLost
}

// replacedCh is closed when the stream will send nothing more, because a
// reconnect replaced it or it was lost.
func (h *streamHandoff) replacedCh() <-chan struct{} {
	if h == nil {
		return nil
	}
	return h.replaced
}

// wasReplaced reports whether a reconnect under the same worker ID replaced the
// stream.
func (h *streamHandoff) wasReplaced() bool {
	if h == nil {
		return false
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.isReplaced && !h.isLost
}

// over reports whether the stream will send nothing more.
func (h *streamHandoff) over() bool {
	if h == nil {
		return false
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.isReplaced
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

// adopt records an assignment an earlier stream sent.
func (h *streamHandoff) adopt(assignmentID string) {
	if h == nil {
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	h.claimed[assignmentID] = struct{}{}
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
