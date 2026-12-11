package api

import (
	"context"
	"encoding/json"
	"time"

	"strait/internal/domain"

	"github.com/google/uuid"
)

type bulkTriggerRunRequest struct {
	job         *domain.Job
	item        BulkTriggerItem
	payload     json.RawMessage
	batchID     string
	now         time.Time
	scheduledAt *time.Time
	expiresAt   time.Time
}

func newBulkTriggerRun(ctx context.Context, request bulkTriggerRunRequest) *domain.JobRun {
	status := domain.RunStateQueued
	if request.scheduledAt != nil && request.scheduledAt.After(request.now) {
		status = domain.RunStateScheduled
	}

	run := &domain.JobRun{
		ID:             uuid.Must(uuid.NewV7()).String(),
		JobID:          request.job.ID,
		ProjectID:      request.job.ProjectID,
		Tags:           mergedRunTags(request.job.Tags, request.item.Tags),
		Status:         status,
		Attempt:        1,
		Payload:        request.payload,
		TriggeredBy:    domain.TriggerManual,
		ScheduledAt:    request.scheduledAt,
		Priority:       request.item.Priority,
		IdempotencyKey: request.item.IdempotencyKey,
		JobVersion:     request.job.Version,
		JobVersionID:   request.job.VersionID,
		CreatedBy:      actorFromContext(ctx),
		BatchID:        request.batchID,
		ExpiresAt:      &request.expiresAt,
		ExecutionMode:  request.job.ExecutionMode,
		QueueName:      request.job.Queue,
		ConcurrencyKey: request.item.ConcurrencyKey,

		MaxAttemptsOverride: request.item.MaxAttempts,

		RunTimeoutSecsOverride: request.item.RunTimeoutSecs,
		TimeoutSecsOverride:    request.item.TimeoutSecs,
	}
	run.Metadata = applyDefaultRunMetadata(run.Metadata, request.job.DefaultRunMetadata)
	return run
}
