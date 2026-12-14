package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"strait/internal/crashpoint"
	"strait/internal/dispatch"
	"strait/internal/domain"
	"strait/internal/httputil"
	"strait/internal/store"
)

// completeRunWithWebhook finishes a running run. The move, its webhook deliveries and the
// endpoint circuit it closes commit together, in a batch with the runs that finish at about the
// same time. Without a database pool it falls back to a plain status update with no deliveries.
func (e *Executor) completeRunWithWebhook(ctx context.Context, run *domain.JobRun, job *domain.Job, to domain.RunStateName, fields map[string]any) error {
	completion := newTerminalRunCompletion(run, job, to, fields)
	crashpoint.Hit(crashpoint.WorkerBeforeComplete)
	err := e.retryTerminalCompletion(ctx, run, job, func(ctx context.Context) error {
		return e.completeRunWithWebhookOnce(ctx, run, job, completion)
	})
	if err == nil {
		crashpoint.Hit(crashpoint.WorkerAfterComplete)
	}
	return err
}

func (e *Executor) completeRunWithWebhookOnce(ctx context.Context, run *domain.JobRun, job *domain.Job, completion terminalRunCompletion) error {
	if e.completions == nil {
		if completion.enqueueWebhook {
			e.logger.Warn("txPool not configured, webhook delivery skipped for completed run",
				"run_id", run.ID, "job_id", job.ID, "webhook_url", httputil.RedactURLForLog(job.WebhookURL))
		}
		return e.store.UpdateRunStatus(ctx, run.ID, completion.from, completion.to, completion.fields)
	}

	deliveries, err := e.terminalDeliveries(job, completion)
	if err != nil {
		return err
	}
	move := store.RunMove{
		RunID:      run.ID,
		From:       completion.from,
		To:         completion.to,
		Fields:     completion.fields,
		Claim:      store.RunClaim(ctx, run.ID),
		Deliveries: deliveries,
		Charge:     &store.RunCharge{},
	}
	if completion.to == domain.RunStateDeadLetter {
		move.DeadLetterLimits = e.deadLetterTrim()
	}
	endpointKey := dispatch.EndpointKey(job.ProjectID, job.EndpointURL)
	if completion.recordEndpointSuccess && e.shouldRecordCircuitSuccess(endpointKey, time.Now()) {
		move.ClosedCircuit = endpointKey
	}
	err = e.completions.submit(ctx, move)
	if err != nil && move.ClosedCircuit != "" {
		e.clearCircuitSuccessSample(endpointKey)
	}
	if err == nil && e.runCostRecorder != nil && move.Charge.Settled {
		e.noteCostSettled(run.ID)
	}
	return err
}

// terminalDeliveries returns the delivery of the job's own webhook, if the finished run owes one.
// Subscription deliveries are not written here: the relay writes them from the event the move
// commits with, so that each carries it.
func (e *Executor) terminalDeliveries(job *domain.Job, completion terminalRunCompletion) ([]store.RunDelivery, error) {
	if !completion.enqueueWebhook {
		return nil, nil
	}
	delivery, err := store.NewRunWebhookDelivery(job, completion.webhookRun, e.webhookMaxRetry)
	if err != nil {
		return nil, fmt.Errorf("build run webhook delivery: %w", err)
	}
	return []store.RunDelivery{delivery}, nil
}

func (e *Executor) retryTerminalCompletion(
	ctx context.Context,
	run *domain.JobRun,
	job *domain.Job,
	fn func(context.Context) error,
) error {
	err := fn(ctx)
	if err == nil || !isRetryableTerminalCompletionError(err) {
		return err
	}
	if ctxErr := ctx.Err(); ctxErr != nil {
		return fmt.Errorf("terminal run persistence retry stopped: %w: %w", ctxErr, err)
	}

	timeout := e.terminalRetryTimeout
	if timeout == 0 {
		timeout = defaultTerminalRetryTimeout
	}
	if timeout < 0 {
		return err
	}
	retryCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	backoff, maxBackoff := e.terminalRetryBackoff()

	attempt := 1
	for {
		e.logger.Warn(
			"retrying terminal run persistence after transient database failure",
			"run_id", run.ID,
			"job_id", job.ID,
			"attempt", attempt,
			"backoff", backoff,
			"error", err,
		)
		timer := time.NewTimer(backoff)
		select {
		case <-retryCtx.Done():
			timer.Stop()
			return fmt.Errorf("terminal run persistence retry exhausted: %w: %w", retryCtx.Err(), err)
		case <-timer.C:
		}

		err = fn(retryCtx)
		if err == nil {
			return nil
		}
		if retryCtx.Err() != nil || !isRetryableTerminalCompletionError(err) {
			return err
		}
		attempt++
		backoff = min(backoff*2, maxBackoff)
	}
}

// terminalRetryBackoff is the first and the longest wait between two attempts to
// persist a terminal run.
func (e *Executor) terminalRetryBackoff() (initial, longest time.Duration) {
	initial = e.terminalRetryInitial
	if initial <= 0 {
		initial = defaultTerminalRetryInitial
	}
	longest = e.terminalRetryMax
	if longest <= 0 {
		longest = defaultTerminalRetryMax
	}
	return initial, max(initial, longest)
}

func isRetryableTerminalCompletionError(err error) bool {
	if err == nil || errors.Is(err, context.Canceled) {
		return false
	}
	if _, ok := errors.AsType[*store.BigValueUnavailableError](err); ok {
		// Object storage did not answer, or it has no such value.
		return !errors.Is(err, store.ErrBlobNotFound)
	}
	return isRetryablePostgresError(err)
}

type terminalRunCompletion struct {
	from                  domain.RunStateName
	to                    domain.RunStateName
	fields                map[string]any
	webhookRun            *domain.JobRun
	recordEndpointSuccess bool
	enqueueWebhook        bool
}

func newTerminalRunCompletion(run *domain.JobRun, job *domain.Job, to domain.RunStateName, fields map[string]any) terminalRunCompletion {
	declared, _ := fields[fieldDeclaredError].(*domain.DeclaredError)
	expectedEnd := to == domain.RunStateFailed && isExpectedEnd(declared)
	return terminalRunCompletion{
		from:                  domain.RunStateRunning,
		to:                    to,
		fields:                fields,
		webhookRun:            runForTerminalWebhook(run, to, fields),
		recordEndpointSuccess: (to == domain.RunStateCompleted || expectedEnd) && job.EndpointURL != "",
		enqueueWebhook:        job.WebhookURL != "",
	}
}

func runForTerminalWebhook(run *domain.JobRun, status domain.RunStateName, fields map[string]any) *domain.JobRun {
	webhookRun := *run
	webhookRun.Status = status
	if result, ok := fields["result"].(json.RawMessage); ok {
		webhookRun.Result = result
	}
	if errMsg, ok := fields[fieldError].(string); ok {
		webhookRun.Error = errMsg
	}
	if reason, ok := fields[fieldFailureReason].(domain.FailureReason); ok {
		webhookRun.FailureReason = reason
	}
	if finishedAt, ok := fields[fieldFinishedAt].(time.Time); ok {
		webhookRun.FinishedAt = &finishedAt
	}
	return &webhookRun
}
