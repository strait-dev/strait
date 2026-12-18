package scheduler

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"time"

	"strait/internal/domain"
	"strait/internal/queue"
	"strait/internal/runs"
	"strait/internal/store"
	"strait/internal/usage"
)

const (
	// batchFlushMaxPages bounds one pass, so that a backlog does not hold the
	// advisory lock for ever. The next pass goes on from the oldest batch left.
	batchFlushMaxPages = 16
)

// BatchFlusher polls for flushable batch groups and creates runs with array payloads.
type BatchFlusher struct {
	store    store.BatchStore
	queue    queue.Queue
	interval time.Duration
}

func NewBatchFlusher(s store.BatchStore, q queue.Queue, interval time.Duration) *BatchFlusher {
	if interval <= 0 {
		interval = time.Second
	}
	return &BatchFlusher{store: s, queue: q, interval: interval}
}

// Job flushes the batches that are full or past their window.
func (f *BatchFlusher) Job() Job {
	return Job{
		Name: "batch_flusher", Interval: f.interval,
		LockID: batchAdvisoryLockID, Locker: f.store, Pass: f.pollLocked,
	}
}

func (f *BatchFlusher) poll(ctx context.Context) {
	if err := f.Job().RunOnce(ctx); err != nil {
		slog.Warn("batch flusher: advisory lock cycle failed", "error", err)
	}
}

// pollLocked flushes due batches page by page until none is left that can
// flush, or the pass has read its most pages. A batch that did not flush is put
// off until the next pass, so it cannot fill the next page.
func (f *BatchFlusher) pollLocked(ctx context.Context) error {
	var held store.HeldBatches
	for page := 0; page < batchFlushMaxPages && ctx.Err() == nil; page++ {
		batches, err := f.store.ListFlushableBatches(ctx, held)
		if err != nil {
			slog.Error("batch flusher: list flushable", "error", err)
			return nil
		}
		flushed := f.flushPage(ctx, batches, &held)
		// A batch can hold more than one run's items, so a page that flushed is
		// read again even when it was not full.
		if flushed == 0 && len(batches) < store.FlushableBatchPage {
			return nil
		}
	}
	return nil
}

// flushPage flushes the batches in turn and returns how many it flushed. It adds
// the ones that stay buffered to held.
func (f *BatchFlusher) flushPage(
	ctx context.Context, batches []store.FlushableBatch, held *store.HeldBatches,
) int {
	flushed := 0
	for _, batch := range batches {
		if slices.Contains(held.ProjectIDs, batch.ProjectID) || slices.Contains(held.WholeJobIDs, batch.JobID) {
			continue
		}
		done, err := f.flush(ctx, batch)
		switch {
		case done:
			flushed++
		case errors.Is(err, errJobRateLimited):
			slog.Info("batch flusher: job deferred by its rate limit", "project_id", batch.ProjectID, "job_id", batch.JobID)
			held.HoldJob(batch.JobID)
		case errors.Is(err, usage.ErrOverLimit), errors.Is(err, usage.ErrServiceDegraded), errors.Is(err, queue.ErrEnqueueThrottled):
			// The limit is the project's, so its other batches would be refused
			// too. The buffered items stay in place and flush when it allows.
			slog.Warn("batch flusher: project deferred by a limit", "project_id", batch.ProjectID, "job_id", batch.JobID, "batch_key", batch.BatchKey, "error", err)
			held.HoldProject(batch.ProjectID)
		default:
			if err != nil {
				slog.Error("batch flusher: flush", "job_id", batch.JobID, "batch_key", batch.BatchKey, "error", err)
			}
			held.HoldBatch(batch)
		}
	}
	return flushed
}

// flush writes one run with the batch's oldest items, under the limits a run of
// the job is held to. It reports false when the items stay buffered or there were
// none: a job that takes no runs and a limit without room both keep them.
func (f *BatchFlusher) flush(ctx context.Context, batch store.FlushableBatch) (bool, error) {
	// A refused enqueue rolls the drain back, so the items stay buffered.
	drained := false
	err := inFireTx(ctx, f.store, batch.ProjectID, func(txCtx context.Context, tx store.DBTX) error {
		job, err := f.admit(txCtx, batch)
		if job == nil || err != nil {
			return err
		}
		drained, err = f.drainIntoRun(txCtx, tx, batch, job)
		return err
	})
	return drained && err == nil, err
}

// admit returns the batch's job when it may start a run now, and nil when the
// job takes none.
func (f *BatchFlusher) admit(ctx context.Context, batch store.FlushableBatch) (*domain.Job, error) {
	scope, err := store.NewProjectScope(batch.ProjectID)
	if err != nil {
		return nil, err
	}
	job, err := f.store.GetJobScoped(ctx, scope, batch.JobID)
	if err != nil {
		return nil, fmt.Errorf("read job: %w", err)
	}
	if err := runs.CheckJob(job); err != nil {
		if _, refused := runs.RejectionReason(err); refused {
			return nil, nil //nolint:nilnil // no job to start a run of, and no failure
		}
		return nil, err
	}
	return job, checkFireLimits(ctx, f.store, job)
}

// drainIntoRun moves the oldest items of the batch into one run. It reports
// whether there were any.
func (f *BatchFlusher) drainIntoRun(
	ctx context.Context, tx store.DBTX, batch store.FlushableBatch, job *domain.Job,
) (bool, error) {
	limit := job.BatchMaxSize
	if limit <= 0 {
		limit = batch.ItemCount
	}
	items, err := f.store.DrainBatchBufferInTx(ctx, tx, batch.JobID, batch.BatchKey, limit)
	if err != nil || len(items) == 0 {
		return false, err
	}
	run, err := buildBatchRun(batch, job, items)
	if err != nil {
		return false, err
	}
	traceparent, links := store.BatchTrace(ctx, items)
	run.Metadata = withTriggerTrace(ctx, "batch.FlushRun", traceparent, links, run.Metadata)
	err = triggerAcceptedRun(ctx, f.queue, tx, run)
	if errors.Is(err, domain.ErrIdempotencyConflict) {
		return true, nil
	}
	return err == nil, err
}

func buildBatchRun(batch store.FlushableBatch, job *domain.Job, items []domain.BatchBufferItem) (*domain.JobRun, error) {
	batchPayload, err := marshalBatchPayload(items)
	if err != nil {
		return nil, err
	}

	now := time.Now()
	expiresAt := now.Add(time.Duration(job.TimeoutSecs)*time.Second + 60*time.Second)
	if job.RunTTLSecs > 0 {
		expiresAt = now.Add(time.Duration(job.RunTTLSecs) * time.Second)
	}

	return &domain.JobRun{
		ID:             domain.NewIDString(),
		JobID:          batch.JobID,
		ProjectID:      batch.ProjectID,
		Tags:           job.Tags,
		Status:         domain.RunStateQueued,
		Attempt:        1,
		Payload:        batchPayload,
		TriggeredBy:    "batch",
		Priority:       items[0].Priority,
		JobVersion:     job.Version,
		JobVersionID:   job.VersionID,
		ExpiresAt:      &expiresAt,
		CreatedBy:      items[0].CreatedBy,
		ExecutionMode:  job.ExecutionMode,
		QueueName:      job.Queue,
		IdempotencyKey: batchIdempotencyKey(batch, items),
	}, nil
}

func marshalBatchPayload(items []domain.BatchBufferItem) (json.RawMessage, error) {
	size := len(`{"items":[]}`)
	for i := range items {
		item := &items[i]
		if item.Payload == nil {
			size += len("null")
			continue
		}
		size += len(item.Payload)
	}
	if len(items) > 1 {
		size += len(items) - 1
	}

	out := make([]byte, 0, size)
	out = append(out, `{"items":[`...)
	for i := range items {
		item := &items[i]
		if i > 0 {
			out = append(out, ',')
		}
		if item.Payload == nil {
			out = append(out, "null"...)
			continue
		}
		out = append(out, item.Payload...)
	}
	out = append(out, `]}`...)
	if !json.Valid(out) {
		return nil, invalidBatchPayloadItemError(items)
	}
	return json.RawMessage(out), nil
}

func invalidBatchPayloadItemError(items []domain.BatchBufferItem) error {
	for i := range items {
		item := &items[i]
		if item.Payload != nil && !json.Valid(item.Payload) {
			return fmt.Errorf("batch payload item %s: invalid JSON", item.ID)
		}
	}
	return errors.New("batch payload: invalid JSON")
}

func batchIdempotencyKey(batch store.FlushableBatch, items []domain.BatchBufferItem) string {
	if len(items) == 0 {
		return ""
	}
	return "batch:" + batch.JobID + ":" + batch.BatchKey + ":" + items[0].ID + ":" + items[len(items)-1].ID
}
