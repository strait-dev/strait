package rest

import (
	"context"
	"encoding/json"
	"time"

	"strait/internal/domain"
	"strait/internal/store"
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
	window := time.Duration(job.DedupWindowSecs) * time.Second
	if large := largePayloadOf(ctx, 0); large != nil {
		return s.findRecentRunByPayloadHash(ctx, job, large.hash, window)
	}
	return s.runIntakeStore().FindRecentRunByPayload(ctx, job.ID, payload, window)
}

// payloadHashStore finds the recent run with a payload that is stored apart from it.
type payloadHashStore interface {
	GetRecentRunByPayloadHash(ctx context.Context, scope store.ProjectScope, jobID, sha256 string, window time.Duration) (*domain.JobRun, error)
}

var _ payloadHashStore = (*store.Queries)(nil)

func (s *Server) findRecentRunByPayloadHash(ctx context.Context, job *domain.Job, hash string, window time.Duration) (*domain.JobRun, error) {
	lookup, ok := s.store.(payloadHashStore)
	if !ok {
		return nil, nil //nolint:nilnil // A store without large payloads has no run with one.
	}
	scope, err := requestProjectScope(job.ProjectID)
	if err != nil {
		return nil, err
	}
	return lookup.GetRecentRunByPayloadHash(ctx, scope, job.ID, hash, window)
}
