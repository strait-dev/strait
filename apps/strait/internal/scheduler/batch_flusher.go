package scheduler

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/google/uuid"

	"strait/internal/domain"
	"strait/internal/queue"
	"strait/internal/store"
	"strait/internal/usage"
)

const batchAdvisoryLockID int64 = 900002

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

func (f *BatchFlusher) pollLocked(ctx context.Context) error {
	batches, err := f.store.ListFlushableBatches(ctx)
	if err != nil {
		slog.Error("batch flusher: list flushable", "error", err)
		return nil
	}

	jobCache := make(map[string]*domain.Job)
	for _, batch := range batches {
		if err := f.flush(ctx, batch, jobCache); err != nil {
			if errors.Is(err, usage.ErrOverLimit) || errors.Is(err, usage.ErrServiceDegraded) {
				// The buffered items stay in place and flush when the limit allows.
				slog.Warn("batch flusher: flush deferred by usage", "job_id", batch.JobID, "batch_key", batch.BatchKey, "error", err)
				continue
			}
			slog.Error("batch flusher: flush", "job_id", batch.JobID, "batch_key", batch.BatchKey, "error", err)
		}
	}
	return nil
}

func (f *BatchFlusher) flush(ctx context.Context, batch store.FlushableBatch, jobCache map[string]*domain.Job) error {
	job, ok := jobCache[batch.JobID]
	if !ok {
		scope, err := store.NewProjectScope(batch.ProjectID)
		if err != nil {
			return fmt.Errorf("batch flusher: read job %s: %w", batch.JobID, err)
		}
		job, err = f.store.GetJobScoped(ctx, scope, batch.JobID)
		if err != nil {
			return err
		}
		jobCache[batch.JobID] = job
	}
	if !job.Enabled {
		return nil
	}

	limit := job.BatchMaxSize
	if limit <= 0 {
		limit = batch.ItemCount
	}

	// A refused enqueue rolls the drain back, so the items stay buffered.
	return f.store.WithTx(ctx, func(txCtx context.Context, tx store.DBTX) error {
		items, err := f.store.DrainBatchBufferInTx(txCtx, tx, batch.JobID, batch.BatchKey, limit)
		if err != nil {
			return err
		}
		if len(items) == 0 {
			return nil
		}
		run, err := buildBatchRun(batch, job, items)
		if err != nil {
			return err
		}
		err = triggerAcceptedRun(txCtx, f.queue, tx, run)
		if errors.Is(err, domain.ErrIdempotencyConflict) {
			return nil
		}
		return err
	})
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
		ID:             uuid.Must(uuid.NewV7()).String(),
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
