package events

import (
	"github.com/google/uuid"

	"strait/internal/store"
)

// jobRunSample is what the job health rollup counts for a run that finished. It
// returns nil for any other event. A run reaches a final state once and the pass
// that publishes the event adds it in the same transaction, so it counts once.
func jobRunSample(e *batchEvent) *store.JobRunSample {
	if !e.fansOut() || !e.finished() || uuid.Validate(e.run.JobID) != nil {
		return nil
	}
	state, _ := runState(e.run.State)
	sample := &store.JobRunSample{
		ProjectID:     e.event.ProjectID,
		JobID:         e.run.JobID,
		CreatedAt:     createdOr(e.run.CreatedAt, e.event.CreatedAt),
		State:         state,
		FailureReason: e.run.FailureReason,
	}
	if e.run.StartedAt != nil && e.run.FinishedAt != nil {
		duration := e.run.FinishedAt.Sub(*e.run.StartedAt)
		sample.Duration = &duration
	}
	return sample
}
