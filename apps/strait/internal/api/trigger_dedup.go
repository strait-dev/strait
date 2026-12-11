package api

import (
	"context"
	"encoding/json"
	"time"

	"strait/internal/domain"
)

func (s *Server) triggerDedupOutput(ctx context.Context, state *triggerRequestState) (*TriggerJobOutput, error) {
	existingRun, err := s.findRecentDeduplicatedRun(ctx, state.job, state.payload)
	if err != nil {
		return nil, internalError("failed to evaluate payload deduplication", err)
	}
	if existingRun == nil {
		return nil, nil //nolint:nilnil // A nil output means no earlier run answers the trigger.
	}
	return triggerRunOutput(existingRun, state.payloadHash, false), nil
}

func (s *Server) findRecentDeduplicatedRun(ctx context.Context, job *domain.Job, payload json.RawMessage) (*domain.JobRun, error) {
	if job == nil || job.DedupWindowSecs <= 0 {
		return nil, nil //nolint:nilnil // No earlier run is not a failure.
	}
	since := time.Now().Add(-time.Duration(job.DedupWindowSecs) * time.Second)
	return s.runIntakeStore().FindRecentRunByPayload(ctx, job.ID, payload, since)
}
