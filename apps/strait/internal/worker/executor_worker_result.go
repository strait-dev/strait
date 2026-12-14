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
	task := domain.WorkerTask{
		ID: result.AssignmentID, RunID: run.ID, ProjectID: run.ProjectID, Attempt: run.Attempt,
		Call: &domain.WorkerCall{Claim: run.ClaimGeneration},
	}
	taskStatus, settled := e.applyWorkerRunResult(ctx, run, job, policy, checked)
	if !settled {
		held, err := e.settleUnappliedResult(ctx, task, checked)
		if err != nil {
			e.logger.Warn("executeWorkerMode: a refused result is left for the sweep", "run_id", run.ID, "error", err)
		}
		settled = err == nil && !held
	}
	if settled {
		e.completeWorkerTask(ctx, result, taskStatus)
	}
	if !checked.Succeeded() {
		recordWorkerRetry(ctx, workerRetryReasonWorkerFailure)
		return workerDispatchOutcomeError
	}
	return workerDispatchOutcomeSuccess
}

// FinalizeWorkerRunResult applies a result no engine waits for: one that came after its dispatch gave
// up, or that the sweep found. The task says which claim of the run the worker answered. The run may
// have been taken from that claim since, on the same attempt too, so the move carries the claim.
func (e *Executor) FinalizeWorkerRunResult(ctx context.Context, task domain.WorkerTask, result workertask.Result) (domain.WorkerTaskStatus, error) {
	closed := workerTaskStatusFor(result)
	scope, err := store.NewProjectScope(task.ProjectID)
	if err != nil {
		return "", fmt.Errorf("finalize worker result: %w", err)
	}
	run, err := e.store.GetRun(ctx, task.RunID)
	if errors.Is(err, store.ErrRunNotFound) {
		// Retention deletes a run and leaves its tasks.
		return closed, nil
	}
	if err != nil {
		return "", fmt.Errorf("load run for worker finalization: %w", err)
	}
	job, err := e.store.GetJobScoped(ctx, scope, run.JobID)
	if err != nil {
		return "", fmt.Errorf("load job for worker finalization: %w", err)
	}
	result = checkedAgainst(result, job.ResultSchema)
	closed = workerTaskStatusFor(result)

	// Before the move as well as after it: applying an answer also counts for the job's health.
	if held, err := e.settleUnappliedResult(ctx, task, result); err != nil || !held {
		return closed, err
	}
	ctx = store.WithRunClaim(ctx, task.RunID, task.Claim())
	if _, transitioned := e.applyWorkerRunResult(ctx, run, job, defaultExecutionPolicy(job).forRun(run), result); transitioned {
		return closed, nil
	}
	held, err := e.settleUnappliedResult(ctx, task, result)
	if err != nil {
		return "", err
	}
	if held {
		return "", errors.New("worker result did not move the run it holds")
	}
	return closed, nil
}

// settleUnappliedResult reports whether the claim of task still holds its run, so that its answer may
// move it. If not, the answer is settled here: it is kept beside the attempt it answers when the run was
// canceled or timed out, and is otherwise ignored, which the run's timeline tells.
func (e *Executor) settleUnappliedResult(ctx context.Context, task domain.WorkerTask, result workertask.Result) (held bool, err error) {
	run, err := e.store.GetRun(ctx, task.RunID)
	if err != nil {
		return false, fmt.Errorf("read the run of a worker result: %w", err)
	}
	if run.Status.IsTerminal() {
		recordLateWorkerResult(ctx, run.Status)
		e.logger.Info("worker result arrived after its run ended and was ignored",
			"run_id", run.ID, "run_state", run.Status, "attempt", task.Attempt)
	}
	if run.Status == domain.RunStateCanceled || run.Status == domain.RunStateTimedOut {
		late := lateResult{Status: string(domain.RunStateCompleted), Result: result.Output}
		if !result.Succeeded() {
			late = lateResult{Status: string(domain.RunStateFailed), Error: result.FailureMessage()}
		}
		run.Attempt = task.Attempt
		e.storeLateResult(ctx, run, late)
		return false, nil
	}
	scope, err := store.NewProjectScope(task.ProjectID)
	if err != nil {
		return false, fmt.Errorf("settle a worker result: %w", err)
	}
	answer := store.AnsweredClaim{
		RunID: task.RunID, TaskID: task.ID, Attempt: task.Attempt, Claim: task.Claim(), Succeeded: result.Succeeded(),
	}
	if !result.Succeeded() {
		answer.Error = result.FailureMessage()
	}
	return e.store.SettleIgnoredWorkerAnswer(context.WithoutCancel(ctx), scope, answer)
}

// workerTaskStatusFor is the status that closes the task of a result.
func workerTaskStatusFor(result workertask.Result) domain.WorkerTaskStatus {
	if result.Succeeded() {
		return domain.WorkerTaskStatusCompleted
	}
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
		switch result.Status {
		case workertask.StatusAbandoned:
			failure = &abandonedTaskError{message: result.FailureMessage()}
		case workertask.StatusRefused:
			failure = &refusedTaskError{message: result.FailureMessage()}
		case workertask.StatusDeclared:
			failure = dispatch.TaskFailure(result)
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
