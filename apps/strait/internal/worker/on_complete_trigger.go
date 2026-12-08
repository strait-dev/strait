package worker

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"strconv"
	"time"

	"strait/internal/domain"
	"strait/internal/store"
)

// chainTimeout bounds starting what a finished run chains to.
const chainTimeout = 30 * time.Second

// ErrChainRefused marks a start that was refused for good: a limit, the state of the job, or a job
// that no longer exists. The chain is not tried again. Any other error from a start may pass.
var ErrChainRefused = domain.ErrChainRefused

// ChainLedger holds the record a run that ended keeps of the chain it still owes. The move that ends
// the run writes the record, so a chain that never started is found again.
type ChainLedger interface {
	FinishRunChain(ctx context.Context, scope store.TenantScope, runID string) error
}

// OnCompleteTrigger handles triggering a workflow or job when a job run completes.
type OnCompleteTrigger struct {
	workflowLookup  WorkflowLookup
	workflowTrigger WorkflowTriggerer
	jobLookup       JobLookup
	jobEnqueuer     JobEnqueuer
	ledger          ChainLedger
	logger          *slog.Logger
}

// NewOnCompleteTrigger creates a new OnCompleteTrigger.
func NewOnCompleteTrigger(lookup WorkflowLookup, trigger WorkflowTriggerer, jobLookup JobLookup, jobEnqueuer JobEnqueuer, logger *slog.Logger) *OnCompleteTrigger {
	if logger == nil {
		logger = slog.Default()
	}
	return &OnCompleteTrigger{
		workflowLookup:  lookup,
		workflowTrigger: trigger,
		jobLookup:       jobLookup,
		jobEnqueuer:     jobEnqueuer,
		logger:          logger,
	}
}

// WithLedger makes the trigger delete the record of a chain once it has started the chain or has
// found it needs none. Without a ledger it deletes nothing.
func (t *OnCompleteTrigger) WithLedger(ledger ChainLedger) *OnCompleteTrigger {
	t.ledger = ledger
	return t
}

// finish deletes the record of the chain of a run whose chain is done. A failed delete leaves the
// record to the relay, which finds that the chain has started and deletes it.
func (t *OnCompleteTrigger) finish(ctx context.Context, run *domain.JobRun) {
	if t.ledger == nil || run == nil || run.ProjectID == "" {
		return
	}
	scope, err := store.NewProjectScope(run.ProjectID)
	if err != nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), chainTimeout)
	defer cancel()
	if err := t.ledger.FinishRunChain(ctx, scope, run.ID); err != nil {
		t.logger.Warn("chain record not deleted", "run_id", run.ID, "error", err)
	}
}

// MaybeTrigger checks if the job has on_complete trigger configured
// and triggers the downstream workflow or job if the run completed successfully. A chain that could
// not start is left to the chain relay, which starts it from the run's record.
func (t *OnCompleteTrigger) MaybeTrigger(ctx context.Context, run *domain.JobRun, job *domain.Job, result json.RawMessage) {
	if err := t.TriggerOnComplete(ctx, run, job, result); err == nil && chainsOnComplete(job) {
		t.finish(ctx, run)
	}
}

// chainsOnComplete reports whether the job chains to a job or a workflow when a run completes. A
// job that does not has nothing to start and no record to delete here: the record the move wrote
// for a chain that only the pinned version had is deleted by the chain relay, which starts nothing
// for it.
func chainsOnComplete(job *domain.Job) bool {
	return job != nil && (job.OnCompleteTriggerWorkflow != "" || job.OnCompleteTriggerJob != "")
}

// chainsOnFailure is chainsOnComplete for a run that ends in failure.
func chainsOnFailure(job *domain.Job) bool {
	return job != nil && (job.OnFailureTriggerWorkflow != "" || job.OnFailureTriggerJob != "")
}

// TriggerOnComplete is MaybeTrigger that reports whether the chain is done. It returns nil when
// every target started, was refused for good, or the run chains to nothing, and an error when a start
// may succeed if tried again. A target that started is not started again by a second call.
func (t *OnCompleteTrigger) TriggerOnComplete(ctx context.Context, run *domain.JobRun, job *domain.Job, result json.RawMessage) error {
	if run == nil || job == nil {
		return nil
	}
	if run.Status != domain.RunStateCompleted {
		return nil
	}

	hasWorkflow := job.OnCompleteTriggerWorkflow != ""
	hasJob := job.OnCompleteTriggerJob != ""
	if !hasWorkflow && !hasJob {
		return nil
	}

	// The run has already ended, so a drain that cancels ctx must not drop what
	// it chains to.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), chainTimeout)
	defer cancel()
	depth, err := t.nextChainDepth(ctx, run, job)
	if err != nil {
		return stoppedChain(err)
	}

	payload := result
	if len(job.OnCompletePayloadMapping) > 0 {
		mapped, mapErr := applyPayloadMapping(result, job.OnCompletePayloadMapping)
		if mapErr != nil {
			t.logger.Warn("on_complete payload mapping failed, using full result",
				"job_id", job.ID,
				"run_id", run.ID,
				"error", mapErr,
			)
		} else {
			payload = mapped
		}
	}

	var workflowErr, jobErr error
	if hasWorkflow {
		workflowErr = t.triggerWorkflow(ctx, run, job, payload, job.OnCompleteTriggerWorkflow, domain.TriggerJobCompletion, depth)
	}
	if hasJob {
		jobErr = t.triggerJob(ctx, run, job, payload, job.OnCompleteTriggerJob, domain.TriggerJobChain, depth)
	}
	return errors.Join(workflowErr, jobErr)
}

// MaybeTriggerOnFailure checks if the job has on_failure trigger configured
// and triggers the downstream workflow or job when the run reaches a terminal failure state.
func (t *OnCompleteTrigger) MaybeTriggerOnFailure(ctx context.Context, run *domain.JobRun, job *domain.Job, errMsg string) {
	if err := t.TriggerOnFailure(ctx, run, job, errMsg); err == nil && chainsOnFailure(job) {
		t.finish(ctx, run)
	}
}

// TriggerOnFailure is MaybeTriggerOnFailure that reports whether the chain is done, as
// TriggerOnComplete does.
func (t *OnCompleteTrigger) TriggerOnFailure(ctx context.Context, run *domain.JobRun, job *domain.Job, errMsg string) error {
	if run == nil || job == nil {
		return nil
	}

	hasWorkflow := job.OnFailureTriggerWorkflow != ""
	hasJob := job.OnFailureTriggerJob != ""
	if !hasWorkflow && !hasJob {
		return nil
	}

	if !isTerminalFailureStatus(run.Status) {
		return nil
	}

	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), chainTimeout)
	defer cancel()
	depth, err := t.nextChainDepth(ctx, run, job)
	if err != nil {
		return stoppedChain(err)
	}

	failurePayload, _ := marshalOnFailurePayload(job, run, errMsg)

	payload := json.RawMessage(failurePayload)
	if len(job.OnFailurePayloadMapping) > 0 {
		mapped, mapErr := applyPayloadMapping(failurePayload, job.OnFailurePayloadMapping)
		if mapErr != nil {
			t.logger.Warn("on_failure payload mapping failed, using full failure context",
				"job_id", job.ID,
				"run_id", run.ID,
				"error", mapErr,
			)
		} else {
			payload = mapped
		}
	}

	var workflowErr, jobErr error
	if hasWorkflow {
		workflowErr = t.triggerWorkflow(ctx, run, job, payload, job.OnFailureTriggerWorkflow, domain.TriggerJobFailure, depth)
	}
	if hasJob {
		jobErr = t.triggerJob(ctx, run, job, payload, job.OnFailureTriggerJob, domain.TriggerJobFailure, depth)
	}
	return errors.Join(workflowErr, jobErr)
}

func isTerminalFailureStatus(status domain.RunStateName) bool {
	return status.IsFailure()
}

func marshalOnFailurePayload(job *domain.Job, run *domain.JobRun, errMsg string) ([]byte, error) {
	originalInput := []byte(run.Payload)
	if originalInput == nil {
		originalInput = []byte("null")
	} else if !json.Valid(originalInput) {
		return json.Marshal(onFailurePayload{
			SourceJobID:   job.ID,
			SourceRunID:   run.ID,
			Error:         errMsg,
			FailureReason: string(run.FailureReason),
			Status:        string(run.Status),
			Attempt:       run.Attempt,
			OriginalInput: run.Payload,
		})
	}

	const (
		onFailurePayloadFixedBytes = 98
		maxIntDecimalBytes         = 20
	)
	payload := make([]byte, 0,
		onFailurePayloadFixedBytes+maxIntDecimalBytes+len(job.ID)+len(run.ID)+len(errMsg)+len(run.FailureReason)+len(run.Status)+len(originalInput))
	payload = append(payload, `{"source_job_id":`...)
	payload = strconv.AppendQuote(payload, job.ID)
	payload = append(payload, `,"source_run_id":`...)
	payload = strconv.AppendQuote(payload, run.ID)
	payload = append(payload, `,"error":`...)
	payload = strconv.AppendQuote(payload, errMsg)
	payload = append(payload, `,"failure_reason":`...)
	payload = strconv.AppendQuote(payload, string(run.FailureReason))
	payload = append(payload, `,"status":`...)
	payload = strconv.AppendQuote(payload, string(run.Status))
	payload = append(payload, `,"attempt":`...)
	payload = strconv.AppendInt(payload, int64(run.Attempt), 10)
	payload = append(payload, `,"original_input":`...)
	payload = append(payload, originalInput...)
	payload = append(payload, '}')
	return payload, nil
}

type onFailurePayload struct {
	SourceJobID   string          `json:"source_job_id"`
	SourceRunID   string          `json:"source_run_id"`
	Error         string          `json:"error"`
	FailureReason string          `json:"failure_reason"`
	Status        string          `json:"status"`
	Attempt       int             `json:"attempt"`
	OriginalInput json.RawMessage `json:"original_input"`
}
