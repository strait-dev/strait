package rest

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"time"

	"github.com/danielgtaylor/huma/v2"

	"strait/internal/domain"
	"strait/internal/store"
)

const bulkTriggerJobRoute = "POST /v2/jobs/{job_id}/bulk-trigger"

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
	ID             string              `json:"id"`
	Status         domain.RunStateName `json:"status"`
	IdempotencyHit bool                `json:"idempotency_hit"`
}

type BulkTriggerResponse struct {
	BatchID string              `json:"bulk_trigger_id"`
	Results []BulkTriggerResult `json:"results"`
	Total   int                 `json:"total"`
	Created int                 `json:"created"`
}

type BulkTriggerJobInput struct {
	JobID       string `path:"job_id"`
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

	batchID := domain.NewIDString()
	now := time.Now()

	projectQuota, err := s.quotaCache.Get(ctx, job.ProjectID)
	if err != nil {
		return nil, internalError("failed to load project quota", err)
	}

	items, refusal := s.readBulkTriggerItems(job, req.Items)
	state := newBulkTriggerState(s, job, projectQuota, batchID, items)
	state.refusal = refusal
	state.base = newTriggerRunBase(ctx, &trace, bulkTriggerJobRoute, now)
	// Every run of the request says the same about who asked: the relay adds which run it was.
	state.base.asked, err = s.askedFor(ctx, domain.AuditActionJobBulkTriggered, map[string]any{fieldBatchID: batchID, fieldTotal: len(req.Items)})
	if err != nil {
		return nil, err
	}
	if err := s.writeBulkTrigger(ctx, state); err != nil {
		return nil, s.triggerLimitAPIError(err, "failed to enqueue bulk trigger")
	}

	markBulkAudited(ctx, state.created)
	if err := s.finishBulkTrigger(ctx, job, batchID, state.created); err != nil {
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

// finishBulkTrigger marks a committed batch finished. A failure to do so is
// logged: its runs are already queued.
func (s *Server) finishBulkTrigger(ctx context.Context, job *domain.Job, batchID string, created int) error {
	scope, err := requestProjectScope(job.ProjectID)
	if err != nil {
		return err
	}
	if err := s.batchOperationStore().FinalizeBatchOperation(ctx, scope, batchID, created); err != nil {
		slog.Error("failed to finalize batch operation", fieldBatchID, batchID, fieldError, err)
	}
	return nil
}

// bulkTriggerTrace checks the trace headers, which belong to the request, so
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
func (s *Server) writeBulkTrigger(ctx context.Context, state *bulkTriggerState) error {
	batch := &domain.BatchOperation{
		ID: state.batchID, ProjectID: state.job.ProjectID, JobID: state.job.ID, ItemCount: len(state.items), CreatedBy: state.base.createdBy,
	}
	return s.withTriggerLimitGuard(ctx, state.job, state.projectQuota, func(guardCtx context.Context, tx store.DBTX) error {
		return s.inSavepoint(guardCtx, tx, func(txCtx context.Context, writeTx store.DBTX) error {
			state.ctx = txCtx
			state.tx = tx
			state.writeTx = writeTx
			if err := s.batchOperationStore().CreateBatchOperation(txCtx, batch); err != nil {
				return fmt.Errorf("create batch operation: %w", err)
			}
			if err := state.admitItems(); err != nil {
				return err
			}
			return state.createRuns()
		})
	})
}
