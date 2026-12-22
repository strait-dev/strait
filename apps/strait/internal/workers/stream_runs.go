package workers

import (
	"sync"
	"time"
)

const (
	// logOwnershipTTL is how long the answer of a worker_tasks lookup is reused
	// for a run this node did not dispatch.
	logOwnershipTTL = 2 * time.Second
	// maxLookedUpRuns bounds the answers one stream keeps. A worker that names
	// more runs than this inside the TTL only causes more lookups.
	maxLookedUpRuns = 1024
	// logLookupTimeout bounds a worker_tasks lookup. It runs on the receive loop, which reads the worker's
	// heartbeats too, so a database that does not answer must not hold it for long.
	logLookupTimeout = time.Second
	// logLookupPause is how long a stream asks nothing after a lookup that failed. The lines of runs only
	// worker_tasks knows are dropped until then.
	logLookupPause = 10 * time.Second
)

// streamRuns holds the runs one worker may publish log lines for, so a line
// needs no query. It lives on the worker's registration; a reconnect under the
// same worker ID and key keeps it, while a rotated key starts fresh. The zero
// value is ready to use, and a nil streamRuns knows nothing.
type streamRuns struct {
	mu sync.Mutex
	// assigned maps a run dispatched from this node to its assignment.
	assigned map[string]string
	// traces maps a run in assigned to the traceparent its assignment carried.
	traces map[string]string
	// looked holds recent worker_tasks answers for runs not in assigned.
	looked map[string]runLookup
	// pausedUntil is when worker_tasks is asked again after a failed lookup.
	pausedUntil time.Time
}

type runLookup struct {
	owned   bool
	expires time.Time
}

// add records that the run was dispatched to the stream.
func (r *streamRuns) add(runID, assignmentID string) {
	if r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.assigned == nil {
		r.assigned = make(map[string]string)
	}
	r.assigned[runID] = assignmentID
	delete(r.looked, runID)
}

// keepTrace records the traceparent of the assignment of a run in assigned.
func (r *streamRuns) keepTrace(runID, traceparent string) {
	if r == nil || traceparent == "" {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.traces == nil {
		r.traces = make(map[string]string)
	}
	r.traces[runID] = traceparent
}

// trace returns the traceparent of the assignment of a run, or "".
func (r *streamRuns) trace(runID string) string {
	if r == nil {
		return ""
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.traces[runID]
}

// remove forgets a dispatch that ended. A later assignment of the same run is
// left alone.
func (r *streamRuns) remove(runID, assignmentID string) {
	if r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.assigned[runID] == assignmentID {
		delete(r.assigned, runID)
		delete(r.traces, runID)
		delete(r.looked, runID)
	}
}

// closed forgets a run whose result the worker has reported, so a later line is
// checked against worker_tasks again.
func (r *streamRuns) closed(runID string) {
	if r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.assigned, runID)
	delete(r.traces, runID)
	delete(r.looked, runID)
}

// check reports whether the worker owns the run. known is false when only
// worker_tasks can tell. While lookups are paused, a run it would have to be asked for is not owned.
func (r *streamRuns) check(runID string, now time.Time) (owned, known bool) {
	if r == nil {
		return false, false
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, ok := r.assigned[runID]; ok {
		return true, true
	}
	if l, ok := r.looked[runID]; ok && now.Before(l.expires) {
		return l.owned, true
	}
	return false, now.Before(r.pausedUntil)
}

// pause stops lookups for logLookupPause.
func (r *streamRuns) pause(now time.Time) {
	if r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.pausedUntil = now.Add(logLookupPause)
}

// remember keeps a worker_tasks answer for logOwnershipTTL.
func (r *streamRuns) remember(runID string, owned bool, now time.Time) {
	if r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.looked == nil || len(r.looked) >= maxLookedUpRuns {
		r.looked = make(map[string]runLookup)
	}
	r.looked[runID] = runLookup{owned: owned, expires: now.Add(logOwnershipTTL)}
}
