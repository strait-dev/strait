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
	} else if ended, ok := e.endedRun(ctx, run.ID); ok {
		e.completeWorkerTask(ctx, result, e.settleLateWorkerResult(ctx, ended, checked))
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
	if run.Status.IsTerminal() {
		return e.settleLateWorkerResult(ctx, run, runResult), nil
	}
	taskStatus, transitioned := e.applyWorkerRunResult(ctx, run, job, policy, runResult)
	if !transitioned {
		if !runResult.Succeeded() {
			return "", errors.New("worker failure finalization did not transition run")
		}
		return "", errors.New("worker success finalization did not transition run")
	}

	return taskStatus, nil
}

// endedRun reads the run again and reports whether it has ended. A read that
// fails reports false, which leaves the worker task for the sweep.
func (e *Executor) endedRun(ctx context.Context, runID string) (*domain.JobRun, bool) {
	run, err := e.store.GetRun(ctx, runID)
	if err != nil {
		e.logger.Warn("executeWorkerMode: read the run after a refused result failed", "run_id", runID, "error", err)
		return nil, false
	}
	return run, run != nil && run.Status.IsTerminal()
}

// settleLateWorkerResult takes a worker's answer for a run that had already
// ended. The run does not change: a canceled or timed out run keeps the answer
// beside its attempt, and any other drops it. It returns the status that closes
// the worker task.
func (e *Executor) settleLateWorkerResult(ctx context.Context, run *domain.JobRun, result workertask.Result) domain.WorkerTaskStatus {
	late := lateResult{Status: string(domain.RunStateCompleted), Result: result.Output}
	taskStatus := domain.WorkerTaskStatusCompleted
	if !result.Succeeded() {
		late = lateResult{Status: string(domain.RunStateFailed), Error: result.FailureMessage()}
		taskStatus = domain.WorkerTaskStatusFailed
	}
	recordLateWorkerResult(ctx, run.Status)
	e.logger.Info("worker result arrived after its run ended and was ignored",
		"run_id", run.ID, "run_state", run.Status, "attempt", run.Attempt)
	if run.Status == domain.RunStateCanceled || run.Status == domain.RunStateTimedOut {
		e.storeLateResult(ctx, run, late)
	}
	return taskStatus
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
