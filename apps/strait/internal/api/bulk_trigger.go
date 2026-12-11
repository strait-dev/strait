package api

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"time"

	"github.com/danielgtaylor/huma/v2"
	"github.com/google/uuid"

	"strait/internal/domain"
	"strait/internal/store"
)

const bulkTriggerJobRoute = "POST /v1/jobs/{jobID}/trigger/bulk"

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

// triggerRequest is the item as the single trigger reads it, so that both go
// through the same checks and build the same run.
func (item BulkTriggerItem) triggerRequest() TriggerRequest {
	return TriggerRequest{
		Payload:        item.Payload,
		Tags:           item.Tags,
		ScheduledAt:    item.ScheduledAt,
		Priority:       item.Priority,
		TTLSecs:        item.TTLSecs,
		ConcurrencyKey: item.ConcurrencyKey,
		MaxAttempts:    item.MaxAttempts,
		RunTimeoutSecs: item.RunTimeoutSecs,
		TimeoutSecs:    item.TimeoutSecs,
	}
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
	JobID       string `path:"jobID"`
	Traceparent string `header:"Traceparent" maxLength:"256"`
	Tracestate  string `header:"Tracestate" maxLength:"8192"`
	SentryTrace string `header:"Sentry-Trace" maxLength:"8192"`
	Baggage     string `header:"Baggage" maxLength:"8192"`
	Body        BulkTriggerRequest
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
	trace, err := bulkTriggerTrace(input)
	if err != nil {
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
	state.trace = trace
	if err := s.writeBulkTrigger(ctx, state, batchOperation, req.Items); err != nil {
		return nil, s.triggerLimitAPIError(err, "failed to enqueue bulk trigger")
	}

	if err := s.finishBulkTrigger(ctx, job, batchID, len(req.Items), state.created); err != nil {
		return nil, err
	}

	return &BulkTriggerJobOutput{
		Body: BulkTriggerResponse{
			BatchID: batchID,
			Results: state.results,
			Total:   len(req.Items),
			Created: state.created,
		},
	}, nil
}

// finishBulkTrigger records what a committed batch created. A failure to mark
// the batch finished is logged: its runs are already queued.
func (s *Server) finishBulkTrigger(ctx context.Context, job *domain.Job, batchID string, total, created int) error {
	scope, err := requestProjectScope(job.ProjectID)
	if err != nil {
		return err
	}
	if err := s.batchOperationStore().FinalizeBatchOperation(ctx, scope, batchID, created); err != nil {
		slog.Error("failed to finalize batch operation", "batch_id", batchID, fieldError, err)
	}
	s.emitAuditEventAsync(ctx, domain.AuditActionJobBulkTriggered, fieldJob, job.ID, map[string]any{
		"batch_id": batchID,
		fieldTotal: total,
		"created":  created,
	})
	return nil
}

// bulkTriggerTrace reads the trace headers, which belong to the request, so
// every run of it carries them.
func bulkTriggerTrace(input *BulkTriggerJobInput) (TriggerJobInput, error) {
	trace := TriggerJobInput{
		Traceparent: input.Traceparent,
		Tracestate:  input.Tracestate,
		SentryTrace: input.SentryTrace,
		Baggage:     input.Baggage,
	}
	if err := validateTriggerTraceHeaders(&trace); err != nil {
		return TriggerJobInput{}, huma.Error400BadRequest(err.Error())
	}
	return trace, nil
}

// writeBulkTrigger writes every item in one transaction: a refused item leaves
// none of the earlier ones behind.
func (s *Server) writeBulkTrigger(ctx context.Context, state *bulkTriggerState, batch *domain.BatchOperation, items []BulkTriggerItem) error {
	return s.withTriggerLimitGuard(ctx, state.job, state.projectQuota, func(guardCtx context.Context, tx store.DBTX) error {
		return s.inSavepoint(guardCtx, tx, func(txCtx context.Context, writeTx store.DBTX) error {
			state.ctx = txCtx
			state.tx = tx
			state.writeTx = writeTx
			if err := s.batchOperationStore().CreateBatchOperation(txCtx, batch); err != nil {
				return fmt.Errorf("create batch operation: %w", err)
			}
			if err := state.loadAdmissionCounters(); err != nil {
				return err
			}
			for _, item := range items {
				if err := state.processItem(item); err != nil {
					return err
				}
			}
			return state.enqueuePendingRuns()
		})
	})
}
