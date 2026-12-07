package api

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"

	"strait/internal/domain"

	"github.com/danielgtaylor/huma/v2"
)

func triggerIdempotencyKey(input *TriggerJobInput) (string, error) {
	idempotencyKey := input.XIdempotencyKey
	if idempotencyKey == "" {
		idempotencyKey = input.IdempotencyKeyAlt
	}
	if len(idempotencyKey) > maxIdempotencyKeyLength {
		return "", huma.Error400BadRequest(
			fmt.Sprintf("idempotency key must be %d characters or fewer", maxIdempotencyKeyLength))
	}
	return idempotencyKey, nil
}

func (s *Server) triggerIdempotencyHit(ctx context.Context, job *domain.Job, idempotencyKey string) (*rawStatusError, error) {
	if idempotencyKey == "" {
		return nil, nil
	}

	existingRun, err := s.runTriggerer().Existing(ctx, job.ID, idempotencyKey)
	if err != nil {
		return nil, huma.Error500InternalServerError("failed to check idempotency key")
	}
	if existingRun == nil {
		return nil, nil
	}

	idempotencyKeyHash := hashIdempotencyKey(idempotencyKey)
	slog.Info("idempotency hit",
		"job_id", job.ID,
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
