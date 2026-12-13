package api

import (
	"context"
	"log/slog"
	"net/http"

	"github.com/danielgtaylor/huma/v2"

	"strait/internal/domain"
)

func triggerIdempotencyKey(input *TriggerJobInput) (string, error) {
	idempotencyKey := input.XIdempotencyKey
	if idempotencyKey == "" {
		idempotencyKey = input.IdempotencyKeyAlt
	}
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
