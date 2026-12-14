package api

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
	since := time.Now().Add(-time.Duration(job.DedupWindowSecs) * time.Second)
	if large := largePayloadOf(ctx, 0); large != nil {
		return s.findRecentRunByPayloadHash(ctx, job, large.hash, since)
	}
	return s.runIntakeStore().FindRecentRunByPayload(ctx, job.ID, payload, since)
}

// payloadHashStore finds the recent run with a payload that is stored apart from it.
type payloadHashStore interface {
	FindRecentRunByPayloadHash(ctx context.Context, scope store.ProjectScope, jobID, sha256 string, since time.Time) (*domain.JobRun, error)
}

var _ payloadHashStore = (*store.Queries)(nil)

func (s *Server) findRecentRunByPayloadHash(ctx context.Context, job *domain.Job, hash string, since time.Time) (*domain.JobRun, error) {
	lookup, ok := s.store.(payloadHashStore)
	if !ok {
		return nil, nil //nolint:nilnil // A store without large payloads has no run with one.
	}
	scope, err := requestProjectScope(job.ProjectID)
	if err != nil {
		return nil, err
	}
	return lookup.FindRecentRunByPayloadHash(ctx, scope, job.ID, hash, since)
}
