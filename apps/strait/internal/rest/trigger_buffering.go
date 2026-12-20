package rest

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"time"

	"strait/internal/domain"
	"strait/internal/runs"
	"strait/internal/store"
)

func (s *Server) handleDebounceTrigger(ctx context.Context, state *triggerRequestState) (*TriggerJobOutput, bool, error) {
	job := state.job
	req := state.req
	if job.DebounceWindowSecs <= 0 {
		return nil, false, nil
	}

	if err := s.checkTriggerDeadLetterLimit(ctx, job.ProjectID, job.ID); err != nil {
		return nil, true, err
	}
	pending := newDebouncePending(ctx, debouncePendingRequest{
		job:     job,
		req:     req,
		payload: state.payload,
	})
	var err error
	if pending.Asked, err = s.askedFor(ctx, domain.AuditActionJobTriggered, debouncedTriggerDetails(&req)); err != nil {
		return nil, true, err
	}
	//nolint:nilaway // prepareTriggerRequest returns a nil state only with an error
	if err := s.withTriggerLimitGuard(ctx, job, state.projectQuota, func(guardCtx context.Context, _ store.DBTX) error {
		return s.runIntakeStore().UpsertDebouncePending(guardCtx, pending)
	}); err != nil {
		return nil, true, s.triggerLimitAPIError(err, "failed to upsert debounce pending")
	}
	markRequestAudited(ctx)
	return &TriggerJobOutput{Body: triggeredJob{Debounced: true, FireAt: &pending.FireAt}}, true, nil
}

//nolint:gocognit,gocyclo,maintidx,cyclop // Admission and the durable buffer write stay together.
func (s *Server) handleBatchTrigger(ctx context.Context, input *TriggerJobInput, state *triggerRequestState) (*TriggerJobOutput, bool, error) {
	job := state.job
	req := state.req
	if job.BatchWindowSecs <= 0 {
		return nil, false, nil
	}

	if err := s.checkTriggerDeadLetterLimit(ctx, job.ProjectID, job.ID); err != nil {
		return nil, true, err
	}
	item := newBatchBufferItem(ctx, batchBufferItemRequest{
		job:     job,
		req:     req,
		payload: state.payload,
	})
	var err error
	if item.Asked, err = s.askedFor(ctx, domain.AuditActionJobTriggered, batchedTriggerDetails(job, &req)); err != nil {
		return nil, true, err
	}
	var batchOutput *TriggerJobOutput
	flush := func(txCtx context.Context, tx store.DBTX) error {
		if err := s.runIntakeStore().InsertBatchBufferItem(txCtx, item); err != nil {
			return fmt.Errorf("insert batch buffer item: %w", err)
		}

		if job.BatchMaxSize <= 0 {
			return nil
		}
		count, countErr := s.runIntakeStore().CountBatchBufferItems(txCtx, job.ID, req.BatchKey)
		if countErr != nil || count < job.BatchMaxSize {
			return countErr
		}
		items, drainErr := s.runIntakeStore().DrainBatchBuffer(txCtx, job.ID, req.BatchKey, job.BatchMaxSize)
		if drainErr != nil || len(items) == 0 {
			return drainErr
		}
		batchRun := s.newBatchFlushRun(ctx, batchFlushRunRequest{
			input: input,
			job:   job,
			items: items,
			now:   time.Now(),
		})
		if _, err := s.runTriggerer().Trigger(txCtx, runs.TriggerRequest{Run: batchRun, Tx: tx, Deferred: true}); err != nil {
			slog.Error("batch immediate flush enqueue failed", fieldJobID, job.ID, fieldError, err)
			return err
		}
		batchOutput = &TriggerJobOutput{Body: triggeredJob{ID: batchRun.ID, Status: batchRun.Status, Batch: true}}
		return nil
	}
	// The drained items and their run commit together or not at all.
	if err := s.withTriggerLimitGuard(ctx, job, state.projectQuota, func(guardCtx context.Context, tx store.DBTX) error {
		return s.inSavepoint(guardCtx, tx, flush)
	}); err != nil {
		if apiErr := enqueueAPIError(err); apiErr != nil {
			return nil, true, apiErr
		}
		return nil, true, s.triggerLimitAPIError(err, "failed to insert batch buffer item")
	}
	markRequestAudited(ctx)
	if batchOutput != nil {
		return batchOutput, true, nil
	}
	return &TriggerJobOutput{Body: triggeredJob{Buffered: true}}, true, nil
}

// debouncedTriggerDetails is what the entry of a trigger that waits in a debounce window says beside when it is due.
func debouncedTriggerDetails(req *TriggerRequest) map[string]any {
	details := map[string]any{fieldPriority: req.Priority, fieldTriggeredBy: domain.TriggerDebounce}
	addKeyHash(details, "debounce_key_hash", req.DebounceKey)
	addTagKeys(details, req.Tags)
	return details
}

// batchedTriggerDetails is what the entry of a trigger that waits in a batch says. The run of the batch, which the last
// trigger of a full one starts, has an entry of its own.
func batchedTriggerDetails(job *domain.Job, req *TriggerRequest) map[string]any {
	details := map[string]any{
		fieldPriority:      req.Priority,
		fieldTriggeredBy:   "batch_buffer",
		"batch_max_size":   job.BatchMaxSize,
		"batch_window_sec": job.BatchWindowSecs,
	}
	addKeyHash(details, "batch_key_hash", req.BatchKey)
	addTagKeys(details, req.Tags)
	return details
}

type debouncePendingRequest struct {
	job     *domain.Job
	req     TriggerRequest
	payload json.RawMessage
}

func newDebouncePending(ctx context.Context, request debouncePendingRequest) *domain.DebouncePending {
	tagsJSON, _ := json.Marshal(request.req.Tags) //nolint:errchkjson // A map of strings always marshals.
	return &domain.DebouncePending{
		JobID:          request.job.ID,
		ProjectID:      request.job.ProjectID,
		DebounceKey:    request.req.DebounceKey,
		Payload:        request.payload,
		Tags:           tagsJSON,
		Priority:       request.req.Priority,
		ConcurrencyKey: request.req.ConcurrencyKey,
		TTLSecs:        request.req.TTLSecs,
		TriggeredBy:    domain.TriggerDebounce,
		CreatedBy:      actorFromContext(ctx),
		Window:         time.Duration(request.job.DebounceWindowSecs) * time.Second,
	}
}

type batchBufferItemRequest struct {
	job     *domain.Job
	req     TriggerRequest
	payload json.RawMessage
}

func newBatchBufferItem(ctx context.Context, request batchBufferItemRequest) *domain.BatchBufferItem {
	tagsJSON, _ := json.Marshal(request.req.Tags) //nolint:errchkjson // A map of strings always marshals.
	return &domain.BatchBufferItem{
		JobID:       request.job.ID,
		ProjectID:   request.job.ProjectID,
		BatchKey:    request.req.BatchKey,
		Payload:     request.payload,
		Tags:        tagsJSON,
		Priority:    request.req.Priority,
		TriggeredBy: domain.TriggerManual,
		CreatedBy:   actorFromContext(ctx),
	}
}
