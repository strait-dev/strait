package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"strait/internal/dispatch"
	"strait/internal/dispatch/workertask"
	"strait/internal/domain"
	"strait/internal/store"
)

func (e *Executor) handleWorkerDispatchResult(
	ctx context.Context,
	run *domain.JobRun,
	job *domain.Job,
	policy executionPolicy,
	result workertask.Result,
) workerDispatchOutcome {
	checked := checkedAgainst(result, job.ResultSchema)
	if taskStatus, transitioned := e.applyWorkerRunResult(ctx, run, job, policy, checked); transitioned {
		e.completeWorkerTask(ctx, result, taskStatus)
	}
	if !checked.Succeeded() {
		recordWorkerRetry(ctx, workerRetryReasonWorkerFailure)
		return workerDispatchOutcomeError
	}
	return workerDispatchOutcomeSuccess
}

// FinalizeWorkerRunResult applies worker-mode completion semantics for a result
// received outside the normal WorkerDispatch wait path, such as a late fallback
// TaskResult or reconnect-reported in-flight task.
func (e *Executor) FinalizeWorkerRunResult(ctx context.Context, runID, status, errorMessage string, output json.RawMessage) (domain.WorkerTaskStatus, error) {
	run, err := e.store.GetRun(ctx, runID)
	if err != nil {
		return "", fmt.Errorf("load run for worker finalization: %w", err)
	}
	scope, err := store.NewProjectScope(run.ProjectID)
	if err != nil {
		return "", fmt.Errorf("load job for worker finalization: %w", err)
	}
	job, err := e.store.GetJobScoped(ctx, scope, run.JobID)
	if err != nil {
		return "", fmt.Errorf("load job for worker finalization: %w", err)
	}

	policy := defaultExecutionPolicy(job).forRun(run)
	runResult := checkedAgainst(workertask.Result{Status: status, Error: errorMessage, Output: output}, job.ResultSchema)
	if run.Status == domain.RunStateCanceled || run.Status == domain.RunStateTimedOut {
		return e.keepLateWorkerResult(ctx, run, runResult), nil
	}
	taskStatus, transitioned := e.applyWorkerRunResult(ctx, run, job, policy, runResult)
	if !transitioned {
		if !runResult.Succeeded() {
			return "", fmt.Errorf("worker failure finalization did not transition run")
		}
		return "", fmt.Errorf("worker success finalization did not transition run")
	}

	return taskStatus, nil
}

// keepLateWorkerResult records a worker's answer for a run that was canceled or
// timed out, and returns the status that closes the worker task.
func (e *Executor) keepLateWorkerResult(ctx context.Context, run *domain.JobRun, result workertask.Result) domain.WorkerTaskStatus {
	if result.Succeeded() {
		e.storeLateResult(ctx, run, lateResult{Status: string(domain.RunStateCompleted), Result: result.Output})
		return domain.WorkerTaskStatusCompleted
	}
	e.storeLateResult(ctx, run, lateResult{Status: string(domain.RunStateFailed), Error: result.FailureMessage()})
	return domain.WorkerTaskStatusFailed
}

// applyWorkerRunResult moves the run by what the worker answered. Only a success
// routes to handleSuccess; every other status goes to handleFailure, so retry
// and dead-letter policy stay in one path.
func (e *Executor) applyWorkerRunResult(
	ctx context.Context,
	run *domain.JobRun,
	job *domain.Job,
	policy executionPolicy,
	result workertask.Result,
) (domain.WorkerTaskStatus, bool) {
	if !result.Succeeded() {
		failure := errors.New(result.FailureMessage())
		if result.Status == workertask.StatusAbandoned {
			failure = &abandonedTaskError{message: result.FailureMessage()}
		}
		return domain.WorkerTaskStatusFailed, e.handleFailure(ctx, run, job, policy, failure, nil)
	}

	return domain.WorkerTaskStatusCompleted, e.handleSuccess(ctx, run, job, result.Output)
}

func (e *Executor) completeWorkerTask(ctx context.Context, result workertask.Result, status domain.WorkerTaskStatus) {
	if err := e.workerDispatcher.CompleteWorkerTask(ctx, &result, status); err != nil {
		e.logger.Warn("executeWorkerMode: complete worker task failed",
			"status", status,
			"error", err,
		)
	}
}

// checkedAgainst turns a success whose output the job's result schema rejects
// into a failure, as dispatch.Call does for an HTTP answer.
func checkedAgainst(r workertask.Result, schema json.RawMessage) workertask.Result {
	if !r.Succeeded() {
		return r
	}
	if err := dispatch.CheckResult(r.Output, schema); err != nil {
		return workertask.Result{AssignmentID: r.AssignmentID, Status: string(domain.RunStateFailed), Error: err.Error()}
	}
	return r
}
