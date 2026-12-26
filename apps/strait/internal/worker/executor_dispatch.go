package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"time"

	"strait/internal/crashpoint"
	"strait/internal/dispatch"
	"strait/internal/domain"
	"strait/internal/httputil"
	"strait/internal/store"
)

const (
	workerRequeueReasonDispatcherUnconfigured = "worker dispatcher not configured"
	workerRequeueReasonDispatchCancelled      = "worker dispatch cancelled"
	workerRequeueReasonNoWorker               = "no worker available"
)

func (e *Executor) execute(ctx context.Context, run *domain.JobRun) {
	ctx = withDispatchCache(ctx)
	// Every status write below is fenced on this claim, so an attempt that
	// outlived its lease cannot end or requeue the attempt that replaced it.
	ctx = store.WithRunClaim(ctx, run.ID, run.ClaimGeneration)
	ec := &ExecutionContext{
		Run:   run,
		Start: time.Now(),
	}

	handler := e.executeInner
	if len(e.middlewares) > 0 {
		handler = Chain(e.middlewares...)(handler)
	}
	handler(ctx, ec)
}

func (e *Executor) executeInner(ctx context.Context, ec *ExecutionContext) {
	run := ec.Run
	if run.Kind == domain.RunKindWorkflow {
		e.admitAndCallWorkflow(ctx, run)
		return
	}

	job, policy, ok := e.resolveDispatchJobAndPolicy(ctx, run)
	if !ok {
		return
	}
	ec.Job = job

	releaseAdmission, ok := e.admitRun(ctx, run, job)
	if !ok {
		return
	}
	if releaseAdmission != nil {
		defer releaseAdmission()
	}
	if e.endPastDeadline(ctx, run, job) {
		return
	}

	switch job.ExecutionMode {
	case domain.ExecutionModeHTTP, "":
		// HTTP dispatch continues below.
	case domain.ExecutionModeWorker:
		e.executeWorkerMode(ctx, run, job, policy)
		return
	default:
		e.logger.Error("unknown execution_mode", "run_id", run.ID, "job_id", run.JobID, "execution_mode", job.ExecutionMode)
		e.handleSystemFailure(ctx, run, fmt.Sprintf("unknown execution_mode: %s", job.ExecutionMode))
		return
	}

	readiness := e.prepareHTTPDispatch(ctx, run, job, policy)
	if !readiness.ok {
		return
	}
	defer readiness.releaseBulkhead()

	if !e.transitionRunToRunning(ctx, run) {
		return
	}
	e.dispatchRunning(ctx, ec, policy, readiness)
}

// dispatchRunning makes the HTTP call of a run that is now running and settles it.
func (e *Executor) dispatchRunning(ctx context.Context, ec *ExecutionContext, policy executionPolicy, readiness httpDispatchReadiness) {
	run, job, executeStart := ec.Run, ec.Job, ec.Start
	if e.endPastDeadline(ctx, run, job) {
		return
	}
	dispatchStarted := time.Now()
	// A panic on the way leaves the error in place.
	outcome := workerDispatchOutcomeError
	defer func() {
		recordWorkerDispatch(context.WithoutCancel(ctx), workerDispatchModeHTTP, outcome, dispatchStarted)
	}()
	if overrideErr, ok := errors.AsType[*dispatch.SetupError](readiness.setupErr); ok {
		e.handleDispatchSetupFailure(ctx, run, job, overrideErr)
		return
	}

	e.heartbeat.RegisterClaim(run.ID, run.ClaimGeneration)
	defer e.heartbeat.Deregister(run.ID, run.ClaimGeneration)

	attemptTimeout := e.dispatchTimeout(job, policy, readiness.prefetch.adaptiveStats)
	// The run token is minted from the run, so it has to know of a stretched attempt.
	if secs := int(math.Ceil(attemptTimeout.Seconds())); secs > job.TimeoutSecs {
		run.TimeoutSecsOverride = secs
	}
	execCtx, cancel := attemptContext(ctx, run, attemptTimeout)
	defer cancel()

	crashpoint.Hit(crashpoint.WorkerBeforeDispatch)
	result, execTrace, err := e.tracedDispatch(execCtx, job, run)
	crashpoint.Hit(crashpoint.WorkerAfterDispatch)
	populateExecutionTraceRunTimings(execTrace, run, executeStart, time.Now())
	if errors.Is(err, domain.ErrRunCanceled) {
		e.leaveCanceledRun(ctx, run, string(dispatchModeHTTP), sendCallPrimary)
		outcome = workerDispatchOutcomeNone
		return
	}
	if err != nil {
		outcome = e.settleFailedDispatch(ctx, failedDispatch{
			run: run, job: job, policy: policy, trace: execTrace, stats: readiness.prefetch.adaptiveStats,
			err: err, attemptTimeout: attemptTimeout, timedOut: execCtx.Err() == context.DeadlineExceeded,
		})
		return
	}

	outcome = e.settleAnswer(ctx, answeredDispatch{
		run: run, job: job, policy: policy, trace: execTrace, stats: readiness.prefetch.adaptiveStats,
	}, result.Output, result.OutputRef)
}

// answeredDispatch is an HTTP attempt whose endpoint answered.
type answeredDispatch struct {
	run    *domain.JobRun
	job    *domain.Job
	policy executionPolicy
	trace  *domain.ExecutionTrace
	stats  *store.JobHealthStats
}

// settleAnswer ends a run with what its endpoint returned. A reference the run may not end with fails
// the attempt, and so does one that could not be taken in time, or a value that cannot be stored.
func (e *Executor) settleAnswer(ctx context.Context, d answeredDispatch, output json.RawMessage, ref *domain.ValueRef) workerDispatchOutcome {
	if err := e.takeResult(ctx, d.run, d.job, ref); err != nil {
		e.handleFailure(ctx, d.run, d.job, d.policy, err, d.trace)
		return workerDispatchOutcomeError
	}
	if ref == nil && e.storeResult(ctx, d.run, output) {
		output = nil
	}
	err := checkRowResult(output)
	if err == nil {
		err = e.handleSuccessWithStats(ctx, d.run, d.job, output, d.trace, d.stats)
	}
	if err != nil && errors.Is(err, dispatch.ErrUnstorableResult) {
		e.handleFailure(ctx, d.run, d.job, d.policy, err, d.trace)
		return workerDispatchOutcomeError
	}
	return workerDispatchOutcomeSuccess
}

// failedDispatch is an HTTP attempt whose primary call returned an error.
type failedDispatch struct {
	run            *domain.JobRun
	job            *domain.Job
	policy         executionPolicy
	trace          *domain.ExecutionTrace
	stats          *store.JobHealthStats
	err            error
	attemptTimeout time.Duration
	timedOut       bool
}

// settleFailedDispatch tries the fallback endpoint and ends the attempt by what came back.
func (e *Executor) settleFailedDispatch(ctx context.Context, d failedDispatch) workerDispatchOutcome {
	run, job, err, timedOut := d.run, d.job, d.err, d.timedOut
	if setupErr, ok := errors.AsType[*dispatch.SetupError](err); ok {
		if e.endPastDeadline(ctx, run, job) {
			return workerDispatchOutcomeTimeout
		}
		e.handleDispatchSetupFailure(ctx, run, job, setupErr)
		return workerDispatchOutcomeError
	}
	fallback := e.tryFallbackDispatch(ctx, job, run, err, d.attemptTimeout)
	if fallback.succeeded {
		return e.settleAnswer(ctx, answeredDispatch{
			run: run, job: job, policy: d.policy, trace: d.trace, stats: d.stats,
		}, fallback.result, fallback.resultRef)
	}
	if errors.Is(fallback.err, domain.ErrRunCanceled) {
		e.leaveCanceledRun(ctx, run, string(dispatchModeHTTP), sendCallFallback)
		return workerDispatchOutcomeNone
	}
	if fallback.err != nil {
		err = fallback.err
		timedOut = fallback.timedOut
	}

	if timedOut {
		e.handleTimeout(ctx, run, job, d.policy, d.trace)
		return workerDispatchOutcomeTimeout
	}
	e.handleFailure(ctx, run, job, d.policy, err, d.trace)
	return workerDispatchOutcomeError
}

// handleDispatchSetupFailure ends an attempt whose call was never built. No
// request was sent, so neither the endpoint circuit nor its health score is
// touched and no attempt is spent on a retry.
func (e *Executor) handleDispatchSetupFailure(ctx context.Context, run *domain.JobRun, job *domain.Job, setupErr *dispatch.SetupError) {
	e.logger.Error("dispatch setup failed, no request sent",
		"run_id", run.ID,
		"job_id", run.JobID,
		"endpoint", httputil.RedactURLForLog(job.EndpointURL),
		"permanent", setupErr.Permanent,
		"error", setupErr,
	)
	if setupErr.Permanent {
		e.handleSystemFailure(ctx, run, "dispatch setup failed")
		return
	}
	retryAt := NextRetryAt(run.Attempt)
	e.snoozeRun(ctx, run, "dispatch inputs unavailable", &retryAt)
}

// transitionRunToRunning records the start of a run handed over in another
// state. A claimed run is running already.
func (e *Executor) transitionRunToRunning(ctx context.Context, run *domain.JobRun) bool {
	from := run.Status
	if from == "" {
		from = domain.RunStateRunning
	}
	if from != domain.RunStateRunning {
		if err := e.store.UpdateRunStatus(ctx, run.ID, from, domain.RunStateRunning, map[string]any{
			fieldStartedAt: time.Now(),
		}); err != nil {
			e.logger.Error(
				"failed to transition to running",
				"run_id", run.ID,
				"job_id", run.JobID,
				"error", err,
			)
			return false
		}
	}
	run.Status = domain.RunStateRunning
	return true
}

// fallbackAttempt is the outcome of the second call of an attempt. The zero
// value means no fallback call was made.
type fallbackAttempt struct {
	result    json.RawMessage
	resultRef *domain.ValueRef
	err       error
	succeeded bool
	// timedOut reports that the fallback's own attempt time ran out.
	timedOut bool
}

// tryFallbackDispatch calls the fallback endpoint after a transient failure of
// the primary. ctx is the run's context, not the one the primary call spent: the
// fallback gets a full attempt timeout of its own, still inside the run timeout.
func (e *Executor) tryFallbackDispatch(
	ctx context.Context,
	job *domain.Job,
	run *domain.JobRun,
	primaryErr error,
	timeout time.Duration,
) fallbackAttempt {
	if job.FallbackEndpointURL == "" || !fallbackWorthTrying(primaryErr) || ctx.Err() != nil || run.PastDeadline(time.Now()) {
		return fallbackAttempt{}
	}
	fallbackCtx, cancel := attemptContext(ctx, run, timeout)
	defer cancel()

	// The fallback sends the same auth and durable-resume headers as the primary,
	// served from the dispatch cache the primary attempt already warmed.
	headers, err := e.dispatchHeaders(fallbackCtx, job, run)
	if err != nil {
		return fallbackAttempt{err: errors.Join(primaryErr, err)}
	}
	target, opts, err := e.httpCall(fallbackCtx, job.FallbackEndpointURL, job, run, headers)
	if err != nil {
		return fallbackAttempt{err: errors.Join(primaryErr, err)}
	}
	if err := e.recordCall(fallbackCtx, run, store.CallFallback); err != nil {
		if errors.Is(err, domain.ErrRunCanceled) {
			return fallbackAttempt{err: err}
		}
		// No second call was made, so the primary's failure stands on its own.
		e.logger.Warn("fallback skipped", "run_id", run.ID, "error", err)
		return fallbackAttempt{}
	}
	result, err := dispatch.Fallback(fallbackCtx, target, run.Payload, opts, primaryErr)
	if result.NotSent {
		e.withdrawCall(fallbackCtx, run, store.CallFallback)
	}
	if err != nil {
		return fallbackAttempt{err: err, timedOut: result.AttemptExpired}
	}
	return fallbackAttempt{result: result.Output, resultRef: result.OutputRef, succeeded: true}
}
