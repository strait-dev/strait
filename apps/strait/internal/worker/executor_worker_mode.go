package worker

import (
	"context"
	"errors"
	"time"

	"strait/internal/dispatch"
	"strait/internal/domain"
)

// noWorkerForJobWait is how long a run stays out of the queue when workers with room in its queue
// do not run its job. It would be claimed again at once otherwise, and refused again.
const noWorkerForJobWait = 2 * time.Second

// noFreeWorkerWait is how long a run stays out of the queue when it was claimed for a slot that was gone. Sent
// back at once it would be claimed and refused in a loop while the count of open slots is behind.
const noFreeWorkerWait = time.Second

// callNotSentWait is how long a run stays out of the queue when its call reached no worker. Those that
// refused it are full or leaving, which the engine may read wrong again a moment later.
const callNotSentWait = time.Second

// executeWorkerMode dispatches a run to a connected gRPC worker. It mirrors
// the HTTP dispatch flow for cost recording, status transitions, and retry logic.
//
// If no worker is currently available for the run's queue, the run is left
// in its current state so it can be re-claimed on the next poll tick.
//
// On a successful result, cost is recorded via RecordWorkerRunCost.
func (e *Executor) executeWorkerMode(ctx context.Context, run *domain.JobRun, job *domain.Job, policies ...executionPolicy) {
	dispatchStarted := time.Now()
	dispatchOutcome := workerDispatchOutcomeSuccess
	defer func() {
		recordWorkerDispatch(context.WithoutCancel(ctx), workerDispatchModeGRPC, dispatchOutcome, dispatchStarted)
	}()

	policy := defaultExecutionPolicy(job).forRun(run)
	if len(policies) > 0 {
		policy = policies[0]
	}

	if e.workerDispatcher == nil {
		e.logger.Warn("worker dispatcher not configured; leaving run queued",
			"run_id", run.ID,
			"job_id", run.JobID,
		)
		dispatchOutcome = workerDispatchOutcomeError
		recordWorkerRetry(ctx, workerRetryReasonDispatcherUnconfigured)
		e.requeueWorkerModeRun(ctx, run, workerRequeueReasonDispatcherUnconfigured, 0)
		return
	}

	if !e.transitionRunToRunning(ctx, run) {
		dispatchOutcome = workerDispatchOutcomeError
		return
	}
	e.heartbeat.RegisterClaim(run.ID, run.ClaimGeneration)
	defer e.heartbeat.Deregister(run.ID, run.ClaimGeneration)

	execCtx, cancel := attemptContext(ctx, run, e.attemptTimeout(policy))
	defer cancel()
	callCtx, stopCall := context.WithCancelCause(execCtx)
	defer stopCall(nil)
	e.heartbeat.StopWhenCanceled(run.ID, run.ClaimGeneration, func() { stopCall(domain.ErrRunCanceled) })

	result, err := e.callWorker(callCtx, run, job)
	if err != nil && result.WorkerTask == nil {
		if errors.Is(err, domain.ErrRunCanceled) || errors.Is(context.Cause(callCtx), domain.ErrRunCanceled) {
			// The run is already canceled, so there is nothing to write. A call the heartbeat did
			// not stop is one the assignment refused, so the worker never got it.
			if context.Cause(callCtx) == nil {
				e.leaveCanceledRun(ctx, run, string(workerDispatchModeGRPC), sendCallPrimary)
			}
			recordWorkerRetry(ctx, workerRetryReasonCancelled)
			dispatchOutcome = workerDispatchOutcomeError
			return
		}
		dispatchOutcome = e.handleWorkerDispatchError(ctx, run, job, policy, err)
		return
	}

	dispatchOutcome = e.handleWorkerDispatchResult(ctx, run, job, policy, *result.WorkerTask)
}

// callWorker makes one call to a connected worker. A task the worker reported as
// failed comes back answered, next to its error.
func (e *Executor) callWorker(ctx context.Context, run *domain.JobRun, job *domain.Job) (dispatch.Result, error) {
	opts, err := runCallOptions(ctx, run)
	if err != nil {
		return dispatch.Result{}, err
	}
	opts.Resume = callResume(run, e.dispatchCheckpoint(ctx, run))
	target := &dispatch.WorkerTarget{Workers: e.workerDispatcher, Run: run, Job: job}
	return dispatch.Call(ctx, target, run.Payload, opts)
}

func (e *Executor) handleWorkerDispatchError(
	ctx context.Context,
	run *domain.JobRun,
	job *domain.Job,
	policy executionPolicy,
	err error,
) workerDispatchOutcome {
	if errors.Is(err, dispatch.ErrCallNotSent) {
		// First, because the cause may be a statement that timed out.
		e.logger.Warn("worker dispatch: the call reached no worker", "run_id", run.ID, "job_id", run.JobID, "error", err)
		recordWorkerRetry(ctx, workerRetryReasonNoWorker)
		e.waitUnsent(ctx, run, "waiting for a worker that takes the call", callNotSentWait)
		return workerDispatchOutcomeError
	}
	if errors.Is(err, context.DeadlineExceeded) {
		// Worker-mode dispatch uses the same execution timeout policy as HTTP mode.
		recordWorkerRetry(ctx, workerRetryReasonTimeout)
		e.handleTimeout(ctx, run, job, policy, nil)
		return workerDispatchOutcomeTimeout
	}
	if errors.Is(err, dispatch.ErrCallRequeued) {
		// The disconnect cleanup already moved the run back to queued and
		// re-enqueued it; another transition here would burn an attempt.
		recordWorkerRetry(ctx, workerRetryReasonDispatchError)
		return workerDispatchOutcomeError
	}
	if errors.Is(err, context.Canceled) {
		recordWorkerRetry(ctx, workerRetryReasonCancelled)
		e.requeueWorkerModeRun(ctx, run, workerRequeueReasonDispatchCancelled, 0)
		return workerDispatchOutcomeError
	}

	// ErrNoWorkerAvailable leaves the run queued, to be claimed again after a moment; any
	// other error is a dispatch failure that follows normal retry policy.
	e.logger.Warn("worker dispatch failed",
		"run_id", run.ID,
		"job_id", run.JobID,
		"error", err,
	)
	if errors.Is(err, dispatch.ErrNoWorkerForJob) {
		recordWorkerRetry(ctx, workerRetryReasonNoWorker)
		e.waitUnsent(ctx, run, "waiting for a worker that runs the job", noWorkerForJobWait)
		return workerDispatchOutcomeError
	}
	if errors.Is(err, dispatch.ErrNoWorkerAvailable) {
		recordWorkerRetry(ctx, workerRetryReasonNoWorker)
		e.requeueWorkerModeRun(ctx, run, workerRequeueReasonNoWorker, noFreeWorkerWait)
		return workerDispatchOutcomeError
	}

	recordWorkerRetry(ctx, workerRetryReasonDispatchError)
	e.handleFailure(ctx, run, job, policy, err, nil)
	return workerDispatchOutcomeError
}
