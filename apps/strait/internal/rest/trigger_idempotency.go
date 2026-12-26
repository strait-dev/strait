package rest

import (
	"cmp"
	"context"
	"errors"
	"log/slog"
	"net/http"

	"github.com/danielgtaylor/huma/v2"

	"strait/internal/domain"
	"strait/internal/store"
)

func triggerIdempotencyKey(input *TriggerJobInput) (string, error) {
	idempotencyKey := cmp.Or(input.IdempotencyKey, input.XIdempotencyKey)
	if err := validateTriggerCallerKey(idempotencyKey); err != nil {
		return "", huma.Error400BadRequest(err.Error())
	}
	return idempotencyKey, nil
}

func (s *Server) triggerIdempotencyHit(ctx context.Context, job *domain.Job, idempotencyKey string) (*rawStatusError, error) {
	if idempotencyKey == "" {
		return nil, nil //nolint:nilnil // No hit is not a failure.
	}

	existingRun, err := s.runTriggerer().Existing(ctx, job.ID, idempotencyKey)
	if err != nil {
		return nil, internalError("failed to check idempotency key", err)
	}
	if existingRun == nil {
		return nil, nil //nolint:nilnil // No hit is not a failure.
	}

	idempotencyKeyHash := hashIdempotencyKey(idempotencyKey)
	slog.Info("idempotency hit",
		fieldJobID, job.ID,
		"idempotency_key_hash", idempotencyKeyHash,
		"existing_run_id", existingRun.ID,
		"existing_run_status", existingRun.Status)
	return idempotencyResponse(existingRun), nil
}

// claimReadsTriggerKey reports whether the claim of the key can take the place of a lookup before it. The claim
// names the run that holds the key, so a trigger that is not refused needs no lookup, and one that is gets it from
// replayOr. That takes a request transaction, which goes on after a refusal, and a trigger that ends in a claim: a
// job that drops or gathers its triggers may answer without one, and a large payload is stored before it.
func claimReadsTriggerKey(ctx context.Context, state *triggerRequestState) bool {
	if state.idempotencyKey == "" || state.large != nil {
		return false
	}
	job := state.job
	if job.DedupWindowSecs > 0 || job.DebounceWindowSecs > 0 || job.BatchWindowSecs > 0 {
		return false
	}
	_, inTx := store.TxFromContext(ctx)
	return inTx
}

// replayOr is the answer to a trigger that was refused before its key was looked up: the run that holds the key,
// which wins over every refusal, or refusal. A nil refusal is a trigger that was not refused.
func replayOr(ctx context.Context, s *Server, state *triggerRequestState, refusal error) error {
	if refusal == nil || !state.keyReadByClaim {
		return refusal
	}
	if _, answered := errors.AsType[*rawStatusError](refusal); answered {
		return refusal
	}
	hit, err := s.triggerIdempotencyHit(ctx, state.job, state.idempotencyKey)
	if err != nil || hit == nil {
		// A lookup that fails after a refusal has the same cause, or says less than the refusal does.
		return refusal
	}
	return hit
}

type triggerIdempotencyResponse struct {
	ID             string              `json:"id"`
	Status         domain.RunStateName `json:"status,omitempty" required:"true"`
	IdempotencyHit bool                `json:"idempotency_hit"`
}

func idempotencyResponse(run *domain.JobRun) *rawStatusError {
	return &rawStatusError{status: http.StatusOK, body: triggerIdempotencyResponse{
		ID:             run.ID,
		Status:         run.Status,
		IdempotencyHit: true,
	}}
}
