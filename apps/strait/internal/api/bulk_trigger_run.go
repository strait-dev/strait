package api

import (
	"context"
	"encoding/json"
	"time"

	"strait/internal/domain"
)

const bulkTriggerJobRoute = "POST /v1/jobs/{jobID}/trigger/bulk"

type bulkTriggerRunRequest struct {
	job         *domain.Job
	item        BulkTriggerItem
	trace       TriggerJobInput
	payload     json.RawMessage
	batchID     string
	now         time.Time
	scheduledAt *time.Time
}

// newBulkTriggerRun builds the run of one item the way a single trigger builds
// its run, and puts it in the batch.
func (s *Server) newBulkTriggerRun(ctx context.Context, request bulkTriggerRunRequest) *domain.JobRun {
	req := request.item.triggerRequest()
	run := s.newImmediateTriggerRun(ctx, &request.trace, &triggerRequestState{
		job:            request.job,
		req:            req,
		payload:        request.payload,
		idempotencyKey: request.item.IdempotencyKey,
	}, immediateTriggerRunConfig{
		route:       bulkTriggerJobRoute,
		scheduledAt: request.scheduledAt,
		expiresAt:   s.triggerExpiresAt(request.job, req, request.scheduledAt, request.now),
		status:      triggerInitialStatus(request.scheduledAt, request.now),
	})
	run.BatchID = request.batchID
	return run
}
