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

	workerResultStatusSuccess = "success"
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
	executeStart := ec.Start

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

	switch job.ExecutionMode {
	case domain.ExecutionModeHTTP, "":
		// HTTP dispatch continues below.
	case domain.ExecutionModeWorker:
		e.executeWorkerMode(ctx, run, job, policy)
		return
	default:
		e.logger.Error("unknown execution_mode", "run_id", run.ID, "job_id", run.JobID, "execution_mode", job.ExecutionMode)
		e.handleSystemFailureWithJob(ctx, run, job, fmt.Sprintf("unknown execution_mode: %s", job.ExecutionMode))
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
	var overrideErr *dispatch.SetupError
	if errors.As(readiness.setupErr, &overrideErr) {
		e.handleDispatchSetupFailure(ctx, run, job, overrideErr)
		return
	}

	e.heartbeat.RegisterClaim(run.ID, run.ClaimGeneration)
	defer e.heartbeat.Deregister(run.ID)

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
		return
	}
	if err != nil {
		var setupErr *dispatch.SetupError
		if errors.As(err, &setupErr) {
			e.handleDispatchSetupFailure(ctx, run, job, setupErr)
			return
		}
		timedOut := execCtx.Err() == context.DeadlineExceeded
		fallback := e.tryFallbackDispatch(ctx, job, run, err, attemptTimeout)
		if fallback.succeeded {
			e.handleSuccessWithStats(ctx, run, job, fallback.result, execTrace, readiness.prefetch.adaptiveStats)
			return
		}
		if errors.Is(fallback.err, domain.ErrRunCanceled) {
			e.leaveCanceledRun(ctx, run, string(dispatchModeHTTP), sendCallFallback)
			return
		}
		if fallback.err != nil {
			err = fallback.err
			timedOut = fallback.timedOut
		}

		if timedOut {
			e.handleTimeout(ctx, run, job, policy, execTrace)
		} else {
			e.handleFailure(ctx, run, job, policy, err, execTrace)
		}
		return
	}

	e.recordHTTPRunCost(ctx, job, run)
	e.handleSuccessWithStats(ctx, run, job, result, execTrace, readiness.prefetch.adaptiveStats)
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
		e.handleSystemFailureWithJob(ctx, run, job, "dispatch setup failed")
		return
	}
	retryAt := NextRetryAt(run.Attempt)
	e.snoozeRun(ctx, run, "dispatch inputs unavailable", &retryAt)
}

// transitionRunToRunning records the start of a run handed over in another
// state. A claimed run is running already, so only the event is published.
func (e *Executor) transitionRunToRunning(ctx context.Context, run *domain.JobRun) bool {
	from := run.Status
	if from == "" {
		from = domain.RunStateRunning
	}
	if from != domain.RunStateRunning {
		if err := e.store.UpdateRunStatus(ctx, run.ID, from, domain.RunStateRunning, map[string]any{
			"started_at": time.Now(),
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
	e.publishEvent(ctx, run, map[string]any{"from": string(from), "to": string(domain.RunStateRunning)})
	return true
}

// fallbackAttempt is the outcome of the second call of an attempt. The zero
// value means no fallback call was made.
type fallbackAttempt struct {
	result    json.RawMessage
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
	target, opts, err := e.httpCall(job.FallbackEndpointURL, job, run, headers)
	if err != nil {
		return fallbackAttempt{err: errors.Join(primaryErr, err)}
	}
	if err := e.checkNotCanceled(fallbackCtx, run); err != nil {
		if errors.Is(err, domain.ErrRunCanceled) {
			return fallbackAttempt{err: err}
		}
		// No second call was made, so the primary's failure stands on its own.
		e.logger.Warn("fallback skipped", "run_id", run.ID, "error", err)
		return fallbackAttempt{}
	}
	result, err := dispatch.Fallback(fallbackCtx, target, run.Payload, opts, primaryErr)
	if err != nil {
		return fallbackAttempt{err: err, timedOut: result.AttemptExpired}
	}
	return fallbackAttempt{result: result.Output, succeeded: true}
}
