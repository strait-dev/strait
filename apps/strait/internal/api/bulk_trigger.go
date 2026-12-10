package api

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"time"

	"strait/internal/domain"
	"strait/internal/store"

	"github.com/google/uuid"
)

type BulkTriggerRequest struct {
	Items []BulkTriggerItem `json:"items" validate:"required,min=1"`
}

type BulkTriggerItem struct {
	Payload        json.RawMessage   `json:"payload,omitempty"`
	ScheduledAt    *time.Time        `json:"scheduled_at,omitempty"`
	Priority       int               `json:"priority,omitempty"`
	IdempotencyKey string            `json:"idempotency_key,omitempty"`
	Tags           map[string]string `json:"tags,omitempty"`
	TTLSecs        *int              `json:"ttl_secs,omitempty"`
	ConcurrencyKey string            `json:"concurrency_key,omitempty"`
	MaxAttempts    int               `json:"max_attempts,omitempty"`
	RunTimeoutSecs int               `json:"run_timeout_secs,omitempty"`
	TimeoutSecs    int               `json:"timeout_secs,omitempty" doc:"Attempt timeout of this run in seconds, in place of the job's. 0 keeps the job's. A value above the job's timeout_secs or the run timeout answers 400."`
}

type BulkTriggerResult struct {
	ID             string `json:"id"`
	Status         string `json:"status"`
	IdempotencyHit bool   `json:"idempotency_hit"`
}

type BulkTriggerResponse struct {
	BatchID string              `json:"batch_id"`
	Results []BulkTriggerResult `json:"results"`
	Total   int                 `json:"total"`
	Created int                 `json:"created"`
}

type BulkTriggerJobInput struct {
	JobID string `path:"jobID"`
	Body  BulkTriggerRequest
}

type BulkTriggerJobOutput struct {
	Body BulkTriggerResponse
}

func (s *Server) handleBulkTriggerJob(ctx context.Context, input *BulkTriggerJobInput) (*BulkTriggerJobOutput, error) {
	job, err := s.loadBulkTriggerJob(ctx, input.JobID)
	if err != nil {
		return nil, err
	}

	req := input.Body
	if err := s.validateBulkTriggerRequest(req); err != nil {
		return nil, err
	}

	batchID := uuid.Must(uuid.NewV7()).String()
	now := time.Now()

	projectQuota, err := s.quotaCache.Get(ctx, job.ProjectID)
	if err != nil {
		return nil, internalError("failed to load project quota", err)
	}

	batchOperation := &domain.BatchOperation{
		ID:        batchID,
		ProjectID: job.ProjectID,
		JobID:     job.ID,
		ItemCount: len(req.Items),
		CreatedBy: actorFromContext(ctx),
	}
	state := newBulkTriggerState(s, job, projectQuota, batchID, req.Items, now)
	if err := s.withTriggerLimitGuard(ctx, job, projectQuota, func(guardCtx context.Context, tx store.DBTX) error {
		// Every item is written in one transaction: a refused item leaves none of
		// the earlier ones behind.
		return s.inSavepoint(guardCtx, tx, func(txCtx context.Context, writeTx store.DBTX) error {
			state.ctx = txCtx
			state.tx = tx
			state.writeTx = writeTx
			if err := s.store.CreateBatchOperation(txCtx, batchOperation); err != nil {
				return fmt.Errorf("create batch operation: %w", err)
			}
			if err := state.loadAdmissionCounters(); err != nil {
				return err
			}

			for _, item := range req.Items {
				if err := state.processItem(item); err != nil {
					return err
				}
			}
			return state.enqueuePendingRuns()
		})
	}); err != nil {
		return nil, s.triggerLimitAPIError(err, "failed to enqueue bulk trigger")
	}

	batchScope, err := requestProjectScope(job.ProjectID)
	if err != nil {
		return nil, err
	}
	if err := s.store.FinalizeBatchOperation(ctx, batchScope, batchID, state.created); err != nil {
		slog.Error("failed to finalize batch operation", "batch_id", batchID, "error", err)
	}

	s.emitAuditEventAsync(ctx, domain.AuditActionJobBulkTriggered, "job", job.ID, map[string]any{
		"batch_id": batchID,
		"total":    len(req.Items),
		"created":  state.created,
	})

	return &BulkTriggerJobOutput{
		Body: BulkTriggerResponse{
			BatchID: batchID,
			Results: state.results,
			Total:   len(req.Items),
			Created: state.created,
		},
	}, nil
}
