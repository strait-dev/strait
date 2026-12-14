package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/google/uuid"

	"strait/internal/dispatch"
	"strait/internal/domain"
	"strait/internal/store"
)

// chainPayload is what a run hands to the job and the pipeline it chains to.
type chainPayload struct {
	document json.RawMessage
	// ref is set in place of document when the payload is the whole result of the run, kept in
	// object storage. A chained job shares the value.
	ref *domain.ValueRef
	// large says that document was made from a value kept in object storage, so it may be too large
	// for the row of a run.
	large bool
}

// completedPayload is the result of run, or what the job's mapping makes of it.
func (t *OnCompleteTrigger) completedPayload(ctx context.Context, run *domain.JobRun, job *domain.Job, result json.RawMessage) (chainPayload, error) {
	whole := chainPayload{document: result, ref: run.ResultRef}
	if len(job.OnCompletePayloadMapping) == 0 {
		return whole, nil
	}
	if run.ResultRef != nil {
		loaded, err := t.load(ctx, run, *run.ResultRef)
		if err != nil {
			return chainPayload{}, err
		}
		result = loaded
	}
	mapped, err := applyPayloadMapping(result, job.OnCompletePayloadMapping)
	if err != nil {
		t.logger.Warn("on_complete payload mapping failed, using full result",
			"job_id", job.ID, "run_id", run.ID, "error", err)
		return whole, nil
	}
	return chainPayload{document: mapped, large: run.ResultRef != nil}, nil
}

// failedPayload describes the failure of run, or is what the job's mapping makes of that. It leaves
// the input of the run out when the two together are larger than a value may be.
func (t *OnCompleteTrigger) failedPayload(ctx context.Context, run *domain.JobRun, job *domain.Job, errMsg string) (chainPayload, error) {
	large := run.PayloadRef != nil
	if large {
		input, err := t.load(ctx, run, *run.PayloadRef)
		if err != nil {
			return chainPayload{}, err
		}
		withInput := *run
		withInput.Payload = input
		run = &withInput
	}
	document, _ := marshalOnFailurePayload(job, run, errMsg)
	if large && domain.CheckValueSize(int64(len(document))) != nil {
		t.logger.Warn("on_failure payload is too large, sending it without the original input", "job_id", job.ID, "run_id", run.ID)
		withoutInput := *run
		withoutInput.Payload = nil
		document, _ = marshalOnFailurePayload(job, &withoutInput, errMsg)
	}
	payload := chainPayload{document: document, large: large}
	if len(job.OnFailurePayloadMapping) == 0 {
		return payload, nil
	}
	mapped, err := applyPayloadMapping(document, job.OnFailurePayloadMapping)
	if err != nil {
		t.logger.Warn("on_failure payload mapping failed, using full failure context",
			"job_id", job.ID, "run_id", run.ID, "error", err)
		return payload, nil
	}
	payload.document = mapped
	return payload, nil
}

// lostPayload ends a chain whose payload is gone for good, and leaves any other error to be tried
// again.
func (t *OnCompleteTrigger) lostPayload(run *domain.JobRun, job *domain.Job, err error) error {
	if !valueLost(err) {
		return err
	}
	t.logger.Error("chain stopped: the value it hands on cannot be read", "job_id", job.ID, "run_id", run.ID, "error", err)
	return nil
}

func (t *OnCompleteTrigger) load(ctx context.Context, run *domain.JobRun, ref domain.ValueRef) (json.RawMessage, error) {
	data, err := t.values.Load(ctx, store.RunValueOwner(run.ProjectID, run.ID), ref)
	if err != nil {
		return nil, fmt.Errorf("load the value of a finished run: %w", err)
	}
	return dispatch.NormalizeResult(data), nil
}

// inline is the payload as a pipeline takes it, which holds no references yet.
func (t *OnCompleteTrigger) inline(ctx context.Context, run *domain.JobRun, p chainPayload) (json.RawMessage, error) {
	if p.ref == nil {
		return p.document, nil
	}
	return t.load(ctx, run, *p.ref)
}

// give makes p the payload of chained, which is not stored yet. A value saved for a run that then
// does not start has no owner, so the sweep deletes it.
func (t *OnCompleteTrigger) give(ctx context.Context, chained *domain.JobRun, p chainPayload) error {
	if p.ref != nil {
		chained.PayloadRef = p.ref
		return nil
	}
	if !p.large || len(p.document) <= domain.InlineValueLimit {
		chained.Payload = p.document
		return nil
	}
	id, err := uuid.NewV7()
	if err != nil {
		return fmt.Errorf("new run id: %w", err)
	}
	chained.ID = id.String()
	ref, err := t.values.Save(ctx, store.RunValueOwner(chained.ProjectID, chained.ID), p.document)
	if err != nil {
		return fmt.Errorf("save the payload of a chained run: %w", err)
	}
	chained.PayloadRef = &ref
	return nil
}

// payloadRefused reports a payload that can never be stored.
func payloadRefused(err error) bool {
	_, tooLarge := errors.AsType[*domain.PayloadTooLargeError](err)
	return tooLarge || valueLost(err)
}
