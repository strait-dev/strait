package workers

import (
	"errors"
	"maps"
	"slices"

	"strait/internal/domain"
	"strait/internal/store"
	workerv1 "strait/internal/workers/proto/workerv1"
)

// What a gateway's registry knows about the tasks of each stream. A task takes a slot of its stream
// when it is queued on it, and gives the slot back once, when the task is over.

var (
	// ErrTargetUnreachable is returned for a worker whose stream has closed or is closing.
	ErrTargetUnreachable = errors.New("the worker's stream is closed")
	// errNoFreeSlot is returned for a worker that has no room for another task, or that takes none.
	errNoFreeSlot = errors.New("the worker has no free slot")
	// errSendQueueFull is returned for a worker that does not read what it was sent.
	errSendQueueFull = errors.New("the worker's send queue is full")
)

// deliver queues a claimed task on the worker's stream and takes one of its slots, or does neither.
// It never waits: one worker must not hold up the tasks of the others. The slot, the place in the
// queue and the record of the task are one step, so a reconnect either finds the task queued or the
// task goes to the new stream.
func (r *ConnectionRegistry) deliver(task *store.GatewayTask, signing callSigning, msg *workerv1.ServerMessage) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	w, ok := r.workers[workerRegistryKey(task.ProjectID, task.WorkerID)]
	if !ok || w.endingLocked() {
		return ErrTargetUnreachable
	}
	if task.Call.Workflow != nil && signingOf(w) != signing {
		return errOtherStream
	}
	if readyFree(w) == 0 {
		return errNoFreeSlot
	}
	select {
	case w.SendCh <- msg:
	default:
		return errSendQueueFull
	}
	r.changeLocked(w, func() { w.SlotsAvailable-- })
	w.tasks[task.ID] = task.RunID
	w.runs.add(task.RunID, task.ID)
	w.runs.keepTrace(task.RunID, task.Call.Trace[traceHeaders[domain.RunMetadataTraceParent]])
	return nil
}

// cancel queues a message that stops a task and gives the task's slot back. A worker that is gone
// needs no telling, and errSendQueueFull asks for another try.
func (r *ConnectionRegistry) cancel(projectID, workerID, taskID string, msg *workerv1.ServerMessage) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	w, ok := r.workers[workerRegistryKey(projectID, workerID)]
	if !ok || w.endingLocked() {
		return ErrTargetUnreachable
	}
	select {
	case w.SendCh <- msg:
	default:
		return errSendQueueFull
	}
	if r.releaseLocked(w, taskID) && w.carried > 0 {
		w.canceled[taskID] = struct{}{}
	}
	return nil
}

// tell queues a message the worker can do without. It is dropped for a worker that is gone or that
// does not read.
func (r *ConnectionRegistry) tell(projectID, workerID string, msg *workerv1.ServerMessage) {
	r.mu.Lock()
	defer r.mu.Unlock()
	w, ok := r.workers[workerRegistryKey(projectID, workerID)]
	if !ok || w.endingLocked() {
		return
	}
	select {
	case w.SendCh <- msg:
	default:
	}
}

// answered gives back the slot of a task the worker answered, whether or not its row took the answer.
func (r *ConnectionRegistry) answered(projectID, workerID, taskID string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if w, ok := r.workers[workerRegistryKey(projectID, workerID)]; ok {
		r.answeredLocked(w, taskID)
	}
}

func (r *ConnectionRegistry) answeredLocked(w *ConnectedWorker, taskID string) {
	if r.releaseLocked(w, taskID) || w.carried == 0 {
		return
	}
	if _, ok := w.canceled[taskID]; ok {
		delete(w.canceled, taskID)
		return
	}
	r.endCarriedLocked(w, taskID)
}

// endCarriedLocked gives back the slot of a call that came over an earlier stream. It reports false for a
// call that holds none: one whose slot came back before, or that the worker reported as ended. A worker
// that names more calls than it has slots taken is still stopping some whose slot another call has by now,
// so the first of them to end give none back. Caller holds r.mu.
func (r *ConnectionRegistry) endCarriedLocked(w *ConnectedWorker, taskID string) bool {
	_, named := w.reported[taskID]
	if w.carried == 0 || (!named && w.unnamedLocked() <= 0) {
		return false
	}
	stopping := named && w.unnamedLocked() < 0
	delete(w.reported, taskID)
	if stopping {
		return false
	}
	w.carried--
	r.creditLocked(w)
	return true
}

// unnamedLocked is how many of the carried slots the worker named no call for. Caller holds r.mu.
func (w *ConnectedWorker) unnamedLocked() int { return int(w.carried) - len(w.reported) }

// giveBack ends the slot of a dispatch. On the stream the slot was taken from it comes back as it is. On a
// newer one the call holds a slot only if it was sent, as any call of an earlier stream does. answered is
// false when the worker may still answer the call.
func (r *ConnectionRegistry) giveBack(projectID string, from reservedStream, taskID string, answered bool) {
	sent := from.handoff.sent(taskID)
	r.mu.Lock()
	defer r.mu.Unlock()
	w, same := r.byToken[from.token]
	if !same {
		w = r.workers[workerRegistryKey(projectID, from.workerID)]
	}
	switch {
	case w == nil || (!same && !sent):
		return
	case same:
		r.creditLocked(w)
	default:
		r.answeredLocked(w, taskID)
	}
	if sent && !answered && w.unnamedLocked() > 0 {
		w.canceled[taskID] = struct{}{}
	}
}

// currentStream is where a message reaches the worker now. Without a stream the channel is nil.
func (r *ConnectionRegistry) currentStream(projectID, workerID string) (sendCh chan<- *workerv1.ServerMessage, token uint64) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	w, ok := r.workers[workerRegistryKey(projectID, workerID)]
	if !ok {
		return nil, 0
	}
	return w.SendCh, w.regToken
}

// runsCall reports whether the worker connected again and named the call as one it still runs.
func (r *ConnectionRegistry) runsCall(projectID, workerID, taskID string) bool {
	r.mu.RLock()
	defer r.mu.RUnlock()
	w, ok := r.workers[workerRegistryKey(projectID, workerID)]
	if !ok || w.endingLocked() {
		return false
	}
	_, named := w.reported[taskID]
	return named
}

// dropCarried gives back the slot of a call of an earlier stream that the worker is told to stop, as
// cancel does for one of this stream.
func (r *ConnectionRegistry) dropCarried(w *ConnectedWorker, taskID string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.byToken[w.regToken] != w {
		return
	}
	if r.endCarriedLocked(w, taskID) && w.carried > 0 {
		w.canceled[taskID] = struct{}{}
	}
}

// releaseLocked ends a task of the stream and reports whether it was one. Caller holds r.mu.
func (r *ConnectionRegistry) releaseLocked(w *ConnectedWorker, taskID string) bool {
	runID, ok := w.tasks[taskID]
	if !ok {
		return false
	}
	delete(w.tasks, taskID)
	w.handoff.forget(taskID)
	w.runs.remove(runID, taskID)
	r.creditLocked(w)
	return true
}

func (r *ConnectionRegistry) creditLocked(w *ConnectedWorker) {
	if w.SlotsAvailable < w.SlotsTotal {
		r.changeLocked(w, func() { w.SlotsAvailable++ })
	}
}

// setCredits makes total the number of calls the worker of the stream holds at once, those it runs included. The
// slots its calls hold stay taken, so a worker that asks for fewer than it runs gets a call only once enough of
// them have ended, and one that asks for none is paused. It reports false when nothing changed: the total is the
// same, or the worker has a newer stream.
func (r *ConnectionRegistry) setCredits(w *ConnectedWorker, total int32) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if w == nil || r.byToken[w.regToken] != w || w.SlotsTotal == total {
		return false
	}
	r.changeLocked(w, func() {
		w.SlotsAvailable += total - w.SlotsTotal
		w.SlotsTotal = total
	})
	return true
}

// heartbeatSlots takes the free slots a heartbeat names. The messages of a worker come in order, so a call it
// answered before the heartbeat is over here too, and what the worker has taken beyond the calls known here is
// code that went on after its call was over. A call that is still on its way to the worker, or a cancel, makes the
// count wrong until the next heartbeat at most. counts says that a 0 of this worker is a number, and not a field
// it does not set.
func (r *ConnectionRegistry) heartbeatSlots(projectID, workerID string, free int32, counts bool) {
	counts = counts || free > 0
	key := workerRegistryKey(projectID, workerID)
	r.mu.RLock()
	w := r.workers[key]
	same := w == nil || ((w.countsSlots || !counts) && w.held == w.heldAt(free))
	r.mu.RUnlock()
	if same {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if w = r.workers[key]; w == nil {
		return
	}
	w.countsSlots = w.countsSlots || counts
	if held := w.heldAt(free); held != w.held {
		r.changeLocked(w, func() { w.held = held })
	}
}

// heldAt is the held slots of a worker that says free of its slots are free. Caller holds the registry's lock.
func (w *ConnectedWorker) heldAt(free int32) int32 {
	if free <= 0 && !w.countsSlots {
		return 0
	}
	return max(w.SlotsAvailable-max(free, 0), 0)
}

// slotsCarried is how many slots the row of the worker says are taken by no open task, so that engines in other
// processes offer no call for them.
func (w *ConnectedWorker) slotsCarried() int32 { return min(w.carried+w.held, w.SlotsTotal) }

// endingLocked reports whether the stream has been told to close. Its cleanup may still be waiting
// for a result to be stored. Caller holds r.mu.
func (w *ConnectedWorker) endingLocked() bool {
	if w.ended || w.handoff.over() {
		return true
	}
	select {
	case <-w.abortCh:
		return true
	case <-w.revokeCh:
		return true
	default:
		return false
	}
}

// unsentLocked takes the tasks the stream holds and never sent. The stream must be over or drain, so that
// none of them is sent later. Caller holds r.mu.
func (w *ConnectedWorker) unsentLocked() []string {
	var unsent []string
	for id := range w.tasks {
		if !w.handoff.sent(id) {
			unsent = append(unsent, id)
			delete(w.tasks, id)
		}
	}
	return unsent
}

// endDelivery stops the stream from sending tasks and returns those it never sent.
func (r *ConnectionRegistry) endDelivery(w *ConnectedWorker) []string {
	w.handoff.lose()
	r.mu.Lock()
	defer r.mu.Unlock()
	return w.unsentLocked()
}

// holdsUnsent reports whether the stream holds tasks it has not sent.
func (r *ConnectionRegistry) holdsUnsent(w *ConnectedWorker) bool {
	r.mu.RLock()
	defer r.mu.RUnlock()
	for id := range w.tasks {
		if !w.handoff.sent(id) {
			return true
		}
	}
	return false
}

// tasksOf returns the open tasks of the stream.
func (r *ConnectionRegistry) tasksOf(w *ConnectedWorker) []string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return slices.Collect(maps.Keys(w.tasks))
}

// tookOver records the tasks of earlier streams that are still open, which the worker reported
// itself. From here on the stream knows every task its worker has open.
func (r *ConnectionRegistry) tookOver(w *ConnectedWorker, open []string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, id := range open {
		if _, known := w.tasks[id]; known {
			continue
		}
		w.tasks[id] = ""
		w.handoff.adopt(id)
		delete(w.reported, id)
		w.carried = max(w.carried-1, 0)
	}
	w.takenOver = true
}

// unknown returns those of tasks whose worker is connected here and does not have them.
func (r *ConnectionRegistry) unknown(tasks []store.ClaimedTask) []string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	var unknown []string
	for _, t := range tasks {
		w, ok := r.workers[workerRegistryKey(t.ProjectID, t.WorkerID)]
		if !ok || !w.takenOver || w.endingLocked() {
			continue
		}
		if _, has := w.tasks[t.ID]; !has {
			unknown = append(unknown, t.ID)
		}
	}
	return unknown
}
