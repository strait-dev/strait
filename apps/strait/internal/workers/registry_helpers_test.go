package workers

import workerv1 "strait/internal/workers/proto/workerv1"

// reserveWorker takes a slot the way a dispatch does and says whose it is.
func reserveWorker(r *ConnectionRegistry, projectID, queue, environmentID string) (workerID string, send chan<- *workerv1.ServerMessage, ok bool) {
	reserved, err := r.reserveStream(projectID, queue, environmentID, "")
	return reserved.workerID, reserved.sendCh, err == nil
}

// pickWorker says which worker a dispatch would take and gives the slot back.
func pickWorker(r *ConnectionRegistry, projectID, queue string) (string, bool) {
	workerID, _, ok := reserveWorker(r, projectID, queue, "")
	if ok {
		r.IncrementProjectSlots(projectID, workerID)
	}
	return workerID, ok
}

// deliverResult hands a result to the waiting dispatch the way the stream
// handler does once the result is stored.
func deliverResult(r *ResultChannelRegistry, runID, projectID, workerID string, result *workerv1.TaskResult) bool {
	sent, err := r.SendAfterHandoff(runID, projectID, workerID, answerFrom(result), func() (bool, error) { return true, nil })
	return sent && err == nil
}

// answerFrom judges a result as the stream handler does. It is nil for no result.
func answerFrom(result *workerv1.TaskResult) *taskAnswer {
	if result == nil {
		return nil
	}
	answer, _ := judgeReport("w", reportOfResult(result))
	return &answer
}
