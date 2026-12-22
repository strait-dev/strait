package worker

import (
	"context"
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
	checked, err := e.checkedAnswer(ctx, run, job, result)
	if err != nil {
		e.logger.Warn("executeWorkerMode: a result is left for the sweep", "run_id", run.ID, "error", err)
		return workerDispatchOutcomeError
	}
	task := domain.WorkerTask{
		ID: result.AssignmentID, RunID: run.ID, ProjectID: run.ProjectID, Attempt: run.Attempt,
		Call: &domain.WorkerCall{Claim: run.ClaimGeneration},
	}
	applied := &appliedTask{id: result.AssignmentID, runID: run.ID}
	taskStatus, settled := e.applyWorkerRunResult(withAppliedTask(ctx, applied), run, job, policy, checked)
	if !settled {
		held, err := e.settleUnappliedResult(ctx, task, checked)
		if err != nil {
			e.logger.Warn("executeWorkerMode: a refused result is left for the sweep", "run_id", run.ID, "error", err)
		}
		settled = err == nil && !held
	}
	if settled && !applied.closed {
		e.completeWorkerTask(ctx, result, taskStatus)
	}
	if !checked.Succeeded() {
		recordWorkerRetry(ctx, workerRetryReasonWorkerFailure)
		return workerDispatchOutcomeError
	}
	return workerDispatchOutcomeSuccess
}

// appliedTask is the worker task whose answer is being applied to its run. The move that ends the run closes
// the task in its own statement and says so in closed. An answer that ends no run, such as one that is retried,
// leaves the task to be closed after it.
type appliedTask struct {
	id     string
	runID  string
	closed bool
}

// closedBy is how a move of the run into state to closes the task. A run that no answer ends has none.
func (t *appliedTask) closedBy(to domain.RunStateName) *store.AnsweredTask {
	if t == nil {
		return nil
	}
	status := domain.WorkerTaskStatusFailed
	if to == domain.RunStateCompleted {
		status = domain.WorkerTaskStatusCompleted
	}
	return &store.AnsweredTask{ID: t.id, Status: status}
}

// moved notes the end of the write that closes the task.
func (t *appliedTask) moved(err error) {
	if t != nil && err == nil {
		t.closed = true
	}
}

type appliedTaskKey struct{}

// withAppliedTask marks ctx as the application of the answer to task. The answer is applied by one goroutine.
func withAppliedTask(ctx context.Context, task *appliedTask) context.Context {
	if task.id == "" {
		return ctx
	}
	return context.WithValue(ctx, appliedTaskKey{}, task)
}

// appliedTaskOf returns the task whose answer ctx applies to the run, or nil. The end of a run may end
// others, such as the run of a pipeline, and those have no task.
func appliedTaskOf(ctx context.Context, runID string) *appliedTask {
	task, _ := ctx.Value(appliedTaskKey{}).(*appliedTask)
	if task == nil || task.runID != runID {
		return nil
	}
	return task
}

// FinalizeWorkerRunResult applies a result no engine waits for: one that came after its dispatch gave
// up, or that the sweep found. The task says which claim of the run the worker answered. The run may
// have been taken from that claim since, on the same attempt too, so the move carries the claim.
func (e *Executor) FinalizeWorkerRunResult(ctx context.Context, task domain.WorkerTask, result workertask.Result) (domain.WorkerTaskStatus, error) {
	if task.Call != nil && task.Call.Workflow != nil {
		return e.finishWorkflowCall(ctx, task, result)
	}
	return e.finalizeJobResult(ctx, task, result)
}

// finalizeJobResult is FinalizeWorkerRunResult for the task of a job run.
func (e *Executor) finalizeJobResult(ctx context.Context, task domain.WorkerTask, result workertask.Result) (domain.WorkerTaskStatus, error) {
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
	result, err = e.checkedAnswer(ctx, run, job, result)
	if err != nil {
		return "", err
	}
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
		late := lateResult{Status: string(domain.RunStateCompleted), Result: inlineOutput(result)}
		late.ResultRef, _ = result.OutputRef()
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
		case workertask.StatusNone, workertask.StatusFailed, workertask.StatusSuccess, workertask.StatusReference:
		}
		return domain.WorkerTaskStatusFailed, e.handleFailure(ctx, run, job, policy, failure, nil)
	}

	err := e.handleSuccess(ctx, run, job, inlineOutput(result))
	if err != nil && errors.Is(err, dispatch.ErrUnstorableResult) {
		return domain.WorkerTaskStatusFailed, e.handleFailure(ctx, run, job, policy, err, nil)
	}
	return domain.WorkerTaskStatusCompleted, err == nil
}

func (e *Executor) completeWorkerTask(ctx context.Context, result workertask.Result, status domain.WorkerTaskStatus) {
	if err := e.workerDispatcher.CompleteWorkerTask(ctx, &result, status); err != nil {
		e.logger.Warn("executeWorkerMode: complete worker task failed",
			"status", status,
			"error", err,
		)
	}
}

// finishWorkflowCall applies the answer to the call of a workflow run that nobody waited for. The workflow
// engine ends the call under the lock of the run, as it ends a call it waited for, and only while the claim of
// the task still holds the run: a later claim made its own call, and this answer moves nothing.
func (e *Executor) finishWorkflowCall(ctx context.Context, task domain.WorkerTask, result workertask.Result) (domain.WorkerTaskStatus, error) {
	closed := workerTaskStatusFor(result)
	if e.workflowCalls == nil {
		return "", errors.New("finalize worker result: a workflow call was answered to an executor without a workflow engine")
	}
	move, err := e.workflowCalls.FinishWorkerCall(ctx, task.RunID, task.Claim(), result)
	if errors.Is(err, store.ErrRunNotFound) {
		// Retention deletes a run and leaves its tasks.
		return closed, nil
	}
	if err != nil {
		return "", fmt.Errorf("finalize worker result: %w", err)
	}
	if move.To != "" {
		e.logger.Debug("a late workflow call answer ended its call", "run_id", task.RunID, "state", string(move.To))
	}
	return closed, nil
}
