package workers

import (
	"sync"

	workerv1 "strait/internal/workers/proto/workerv1"
)

// maxExtraResultWrites bounds the results of this node that are stored beside the
// receive loop of their stream. Each holds at most one connection of the dispatch
// pool. A result that finds none free is stored by the receive loop itself, so a
// node never holds more than one connection for each stream and these.
const maxExtraResultWrites = 4

// takeResultWrite takes one of the node's extra result writes if one is free.
func (s *workerService) takeResultWrite() bool {
	select {
	case s.resultWrites <- struct{}{}:
		return true
	default:
		return false
	}
}

func (s *workerService) endResultWrite() { <-s.resultWrites }

// storingResults knows the results of one stream that are being stored beside its
// receive loop, so that nothing else of the same run overtakes them.
type storingResults struct {
	mu    sync.Mutex
	byRun map[string]chan struct{}
}

// begin notes that a result of the run is being stored, until the returned
// function is called. The caller has waited for an earlier one.
func (r *storingResults) begin(runID string) (end func()) {
	stored := make(chan struct{})
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.byRun == nil {
		r.byRun = make(map[string]chan struct{})
	}
	r.byRun[runID] = stored
	return func() {
		r.mu.Lock()
		defer r.mu.Unlock()
		delete(r.byRun, runID)
		close(stored)
	}
}

// wait returns once no result of the run is being stored.
func (r *storingResults) wait(runID string) {
	r.mu.Lock()
	stored, storing := r.byRun[runID]
	r.mu.Unlock()
	if storing {
		<-stored
	}
}

// runIDOf is the run a message belongs to, or empty.
func runIDOf(msg *workerv1.WorkerMessage) string {
	switch p := msg.GetPayload().(type) {
	case *workerv1.WorkerMessage_TaskResult:
		return p.TaskResult.GetRunId()
	case *workerv1.WorkerMessage_LogLine:
		return p.LogLine.GetRunId()
	case *workerv1.WorkerMessage_Ack:
		return p.Ack.GetId()
	default:
		return ""
	}
}
