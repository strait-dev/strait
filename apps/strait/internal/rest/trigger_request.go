package rest

import (
	"context"
	"encoding/json"

	"github.com/danielgtaylor/huma/v2"

	"strait/internal/domain"
	"strait/internal/store"
)

type triggerRequestState struct {
	job            *domain.Job
	req            TriggerRequest
	payload        json.RawMessage
	payloadHash    string
	idempotencyKey string
	projectQuota   *store.ProjectQuota
	// keyReadByClaim says that the key was not looked up: the enqueue learns who holds it, and
	// replayOr looks it up before any refusal.
	keyReadByClaim bool
	// large is set when payload is stored apart from the run.
	large *largePayload
}

func (s *Server) prepareTriggerRequest(
	ctx context.Context,
	input *TriggerJobInput,
	job *domain.Job,
	req TriggerRequest,
) (*triggerRequestState, *rawStatusError, error) {
	large := largePayloadOf(ctx, 0)
	payload, payloadHash, err := readTriggerPayload(req.Payload, job, large)
	if err != nil {
		return nil, nil, err
	}

	idempotencyKey, err := triggerIdempotencyKey(input)
	if err != nil {
		return nil, nil, err
	}
	state := &triggerRequestState{
		job:            job,
		req:            req,
		payload:        payload,
		payloadHash:    payloadHash,
		idempotencyKey: idempotencyKey,
		large:          large,
	}
	state.keyReadByClaim = claimReadsTriggerKey(ctx, state)
	if !state.keyReadByClaim {
		idempotencyHit, err := s.triggerIdempotencyHit(ctx, job, idempotencyKey)
		if err != nil {
			return nil, nil, err
		}
		if idempotencyHit != nil {
			return nil, idempotencyHit, nil
		}
	}

	if err := s.checkTriggerDispatchPriority(ctx, job.ProjectID, req.Priority); err != nil {
		return nil, nil, replayOr(ctx, s, state, err)
	}

	state.projectQuota, err = s.quotaCache.Get(ctx, job.ProjectID)
	if err != nil {
		return nil, nil, replayOr(ctx, s, state, internalError("failed to load project quota", err))
	}

	if err := s.checkTriggerDailyCostBudget(ctx, job.ProjectID, state.projectQuota); err != nil {
		return nil, nil, replayOr(ctx, s, state, err)
	}
	return state, nil, nil
}

// readTriggerPayload holds a payload to the job's schema and returns it in canonical form with its hash.
// Both were done for a large payload before it was stored.
func readTriggerPayload(sent json.RawMessage, job *domain.Job, large *largePayload) (payload json.RawMessage, hash string, err error) {
	if large != nil {
		return large.document, large.hash, nil
	}
	if err := validatePayloadAgainstSchema(sent, job.PayloadSchema); err != nil {
		return nil, "", huma.Error400BadRequest("payload validation failed: " + err.Error())
	}
	if payload, hash, err = canonicalizePayload(sent); err != nil {
		return nil, "", huma.Error400BadRequest("invalid payload: " + err.Error())
	}
	return payload, hash, nil
}
