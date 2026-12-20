package workers

import (
	"strait/internal/domain"
	"strait/internal/publicid"
	workerv1 "strait/internal/workers/proto/workerv1"
)

// publicRunID is a run id as a worker sees it, with its prefix. An id that has no public form stays as
// it is, and internalRunID reads both.
func publicRunID(runID string) string {
	return publicid.Encode(domain.IDPrefixRun, runID)
}

// internalRunID is the id of the run a worker names. Text that is no public run id is returned as it
// is: a UUID is the id itself, and anything else names no run.
func internalRunID(runID string) string {
	id, err := domain.ParseID(domain.IDPrefixRun, runID)
	if err != nil {
		return runID
	}
	return id.String()
}

// readRunID turns the run id of a worker's message into the internal one, before anything compares it.
func readRunID(msg *workerv1.WorkerMessage) {
	if r := msg.GetTaskResult(); r != nil {
		r.RunId = internalRunID(r.GetRunId())
	}
	if l := msg.GetLogLine(); l != nil {
		l.RunId = internalRunID(l.GetRunId())
	}
	if a := msg.GetAck(); a != nil {
		a.Id = internalRunID(a.GetId())
	}
	for _, t := range msg.GetRegistration().GetInFlightTasks() {
		if t != nil {
			t.RunId = internalRunID(t.GetRunId())
		}
	}
}
