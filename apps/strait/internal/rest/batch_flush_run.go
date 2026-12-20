package rest

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"go.opentelemetry.io/otel/trace"

	"strait/internal/domain"
	"strait/internal/runs"
	"strait/internal/store"
)

const triggerJobRoute = "POST /v2/jobs/{job_id}/trigger"

type batchFlushRunRequest struct {
	input *TriggerJobInput
	job   *domain.Job
	items []domain.BatchBufferItem
	now   time.Time
}

// newBatchFlushRun is the run of a batch that is full. It takes the priority and the creator of the oldest
// item, as the run of a batch whose window ended does (scheduler.BatchFlusher).
func (s *Server) newBatchFlushRun(ctx context.Context, request batchFlushRunRequest) *domain.JobRun {
	batchPayload, _ := batchFlushPayload(request.items)
	// The run is in the trace of the request that filled the batch. The earlier triggers lead to it by a link.
	_, links := store.BatchTrace(ctx, request.items)
	for _, link := range links {
		trace.SpanFromContext(ctx).AddLink(link)
	}
	metadata := newTriggerRunMetadata(ctx, request.input, triggerJobRoute).newMap("")

	return runs.NewRun(request.job, runs.Spec{
		Run: domain.JobRun{
			Payload:     batchPayload,
			TriggeredBy: fieldBatch,
			Priority:    request.items[0].Priority,
			CreatedBy:   request.items[0].CreatedBy,
			Metadata:    metadata,
		},
		JobDefaults: true,
		DefaultTTL:  s.defaultRunTTL(),
		Now:         request.now,
	})
}

func batchFlushPayload(items []domain.BatchBufferItem) (json.RawMessage, error) {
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
		return nil, errors.New("batch flush payload item: invalid JSON")
	}
	return json.RawMessage(out), nil
}
