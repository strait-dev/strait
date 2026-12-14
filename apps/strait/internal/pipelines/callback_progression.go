package pipelines

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"
	"unicode/utf8"

	"go.opentelemetry.io/otel"
	otelmetric "go.opentelemetry.io/otel/metric"

	"strait/internal/domain"
	storepkg "strait/internal/store"
)

var stepQueueDuration otelmetric.Float64Histogram

// init registers the pipeline step queue metric as a package-level instrument.
// The metric is emitted from hot callback paths, so callers should not pay a
// per-callback lookup cost.
func init() {
	meter := otel.Meter("strait/pipeline")
	stepQueueDuration, _ = meter.Float64Histogram(
		"strait_pipeline_step_queue_seconds",
		otelmetric.WithDescription("Time between step run creation and scheduling"),
		otelmetric.WithUnit("s"),
		otelmetric.WithExplicitBucketBoundaries(0.1, 0.5, 1, 5, 10, 30, 60, 300), //nolint:mnd // Bucket bounds in seconds.
	)
}

// pipelineProgressionShouldStop reports whether no step of the run may start now: the run is paused,
// final, or a retry that waits for the undo of an older run.
func pipelineProgressionShouldStop(run *domain.PipelineRun) bool {
	return run.Status == domain.WfStatusPaused || run.Status.IsTerminal() || run.Held()
}

func (s *StepCallback) recordStepWaitDuration(ctx context.Context, stepRun domain.PipelineStepRun) {
	if s.metrics == nil {
		return
	}
	if stepRun.CreatedAt.IsZero() {
		return
	}
	wait := time.Since(stepRun.CreatedAt).Seconds()
	if wait < 0 {
		wait = 0
	}
	s.metrics.PipelineStepWaitDuration.Record(ctx, wait)
}

func (s *StepCallback) checkPipelineCompletion(ctx context.Context, pipelineRunID string, wc *wfCtx) error {
	scope, err := wc.scope()
	if err != nil {
		return err
	}
	summary, err := s.store.GetPipelineStepCompletionSummaryScoped(ctx, scope, pipelineRunID)
	if err != nil {
		return fmt.Errorf("get pipeline step completion summary: %w", err)
	}
	if summary.NonTerminalCount > 0 {
		return nil
	}

	// Re-fetch the pipeline run for fresh terminal status check (concurrent completions can race).
	wfRun, err := s.store.GetPipelineRunScoped(ctx, scope, pipelineRunID)
	if err != nil {
		return fmt.Errorf("get pipeline run: %w", err)
	}
	if wfRun.Status.IsTerminal() {
		return nil
	}
	// Update wc.run so downstream (propagateToParent) sees the latest state.
	wc.run = wfRun

	now := time.Now()
	if hasBlockingFailedStep(wc.steps, summary.FailedStepRefs) {
		return s.failPipelineRun(ctx, scope, wfRun, now)
	}

	if err := s.setPipelineRunStatus(ctx, wfRun.ProjectID, wfRun.ID, wfRun.Status, domain.WfStatusCompleted, map[string]any{fieldFinishedAt: now}); err != nil {
		return fmt.Errorf("mark pipeline run completed: %w", err)
	}
	s.after(ctx, func(ctx context.Context) { recordPipelineActiveRunDelta(ctx, -1) })
	wfRun.Status = domain.WfStatusCompleted
	wfRun.FinishedAt = &now
	if wfRun.ParentPipelineRunID != "" {
		stepRuns, listErr := s.store.ListStepRunsByPipelineRunScoped(ctx, scope, pipelineRunID, maxStepRunsListed, nil)
		if listErr != nil {
			return fmt.Errorf("list step runs: %w", listErr)
		}
		return s.propagateToParent(ctx, wfRun, stepRuns)
	}
	return nil
}

// failPipelineRun ends a run because of a failed step, starts the undo its pipeline asks for, and tells the
// parent.
func (s *StepCallback) failPipelineRun(ctx context.Context, scope storepkg.ProjectScope, wfRun *domain.PipelineRun, now time.Time) error {
	if err := s.setPipelineRunStatus(ctx, wfRun.ProjectID, wfRun.ID, wfRun.Status, domain.WfStatusFailed, map[string]any{
		fieldFinishedAt: now, fieldFailureReason: string(domain.FailureReasonJobError),
	}); err != nil {
		return fmt.Errorf("mark pipeline run failed: %w", err)
	}
	s.after(ctx, func(ctx context.Context) { recordPipelineActiveRunDelta(ctx, -1) })
	wfRun.Status = domain.WfStatusFailed
	wfRun.FinishedAt = &now
	if err := s.beginUndoAtEnd(ctx, wfRun); err != nil {
		return err
	}
	if wfRun.ParentPipelineRunID != "" {
		stepRuns, listErr := s.store.ListStepRunsByPipelineRunScoped(ctx, scope, wfRun.ID, maxStepRunsListed, nil)
		if listErr != nil {
			return fmt.Errorf("list step runs: %w", listErr)
		}
		return s.propagateToParent(ctx, wfRun, stepRuns)
	}
	return nil
}

func hasBlockingFailedStep(steps []domain.PipelineStep, failedStepRefs []string) bool {
	switch len(failedStepRefs) {
	case 0:
		return false
	case 1:
		return failurePolicyForStepRef(steps, failedStepRefs[0]) != domain.Continue
	}

	failedRefs := make(map[string]struct{}, len(failedStepRefs))
	for _, stepRef := range failedStepRefs {
		failedRefs[stepRef] = struct{}{}
	}
	for i := range steps {
		step := &steps[i]
		if _, failed := failedRefs[step.StepRef]; failed {
			if step.OnFailure != domain.Continue {
				return true
			}
			delete(failedRefs, step.StepRef)
		}
	}
	return len(failedRefs) > 0
}

func failurePolicyForStepRef(steps []domain.PipelineStep, stepRef string) domain.FailurePolicy {
	for i := range steps {
		step := &steps[i]
		if step.StepRef == stepRef {
			return step.OnFailure
		}
	}
	return ""
}

// propagateToParent propagates the terminal status of a child pipeline run
// back to the parent step run that spawned it via sub_pipeline.
//
//nolint:cyclop,gocognit,gocyclo,maintidx,nestif // Finalizes the parent step of a child run; the finalize path stays whole.
func (s *StepCallback) propagateToParent(ctx context.Context, childRun *domain.PipelineRun, childStepRuns []domain.PipelineStepRun) error {
	if childRun.ParentPipelineRunID == "" {
		return nil
	}
	if !childRun.Status.IsTerminal() {
		return nil
	}

	// The child's lock is already held, so parents are always locked after their
	// children.
	parents, err := s.store.LockPipelineRuns(ctx, []string{childRun.ParentPipelineRunID})
	if err != nil {
		return fmt.Errorf("get parent pipeline run: %w", err)
	}
	if len(parents) == 0 {
		s.logger.Warn("parent pipeline run not found for sub-pipeline propagation",
			"child_run_id", childRun.ID, "parent_run_id", childRun.ParentPipelineRunID)
		return nil
	}
	parentRun := &parents[0]
	if parentRun.Status.IsTerminal() {
		return nil
	}

	var parentStepRun *domain.PipelineStepRun
	if childRun.ParentStepRunID != "" {
		parentScope, scopeErr := projectScopeOf(parentRun.ProjectID)
		if scopeErr != nil {
			return scopeErr
		}
		parentStepRun, err = s.store.GetPipelineStepRunScoped(ctx, parentScope, childRun.ParentStepRunID)
		if err != nil {
			return fmt.Errorf("get parent step run by id for sub-pipeline: %w", err)
		}
	}

	if parentStepRun == nil {
		// Backward-compatible fallback for runs created before parent_step_run_id existed.
		parentDefinition, listErr := s.loadDefinition(ctx, parentRun)
		if listErr != nil {
			return fmt.Errorf("load parent step definitions: %w", listErr)
		}

		var matchingStepRef string
		for i := range parentDefinition.steps {
			step := &parentDefinition.steps[i]
			if step.StepType == domain.PipelineStepTypeSubPipeline && step.SubPipelineID == childRun.PipelineID {
				matchingStepRef = step.StepRef
				break
			}
		}
		if matchingStepRef == "" {
			s.logger.Warn("no matching sub_pipeline step found in parent",
				"child_run_id", childRun.ID, "child_pipeline_id", childRun.PipelineID,
				"parent_run_id", parentRun.ID)
			return nil
		}

		parentScope, scopeErr := projectScopeOf(parentRun.ProjectID)
		if scopeErr != nil {
			return scopeErr
		}
		parentStepRun, err = s.store.GetStepRunByPipelineRunAndRefScoped(ctx, parentScope, parentRun.ID, matchingStepRef)
		if err != nil {
			return fmt.Errorf("get parent step run for sub-pipeline fallback: %w", err)
		}
	}
	if parentStepRun == nil || parentStepRun.Status.IsTerminal() {
		return nil
	}

	now := time.Now()
	from := parentStepRun.Status
	finished := *parentStepRun
	finished.FinishedAt = &now
	switch childRun.Status {
	case domain.WfStatusCompleted:
		// Aggregate child step outputs as the parent step's output.
		finished.Status = domain.StepCompleted
		finished.Output = aggregateChildStepOutputs(childStepRuns)
	case domain.WfStatusFailed:
		finished.Status = domain.StepFailed
		finished.Error = childRun.Error
		if finished.Error == "" {
			finished.Error = fmt.Sprintf("sub-pipeline %s failed", childRun.PipelineID)
		}
	default:
		// Canceled or timed_out child pipelines fail the parent step.
		finished.Status = domain.StepFailed
		finished.Error = fmt.Sprintf("sub-pipeline %s ended with status %s", childRun.PipelineID, childRun.Status)
	}

	parentWc, err := s.wfCtxFor(ctx, parentRun)
	if err != nil {
		return fmt.Errorf("load parent pipeline context: %w", err)
	}
	if err := s.finishSteps(ctx, []finishedStep{{wc: parentWc, step: finished, from: from}}); err != nil {
		return fmt.Errorf("advance parent step %s after sub-pipeline: %w", finished.StepRef, err)
	}
	return nil
}

func aggregateChildStepOutputs(childStepRuns []domain.PipelineStepRun) json.RawMessage {
	if len(childStepRuns) == 0 {
		return nil
	}
	outputCount := 0
	size := 2
	for i := range childStepRuns {
		if len(childStepRuns[i].Output) == 0 {
			continue
		}
		if outputCount > 0 {
			size++
		}
		size += len(childStepRuns[i].StepRef) + len(childStepRuns[i].Output) + 3
		outputCount++
	}
	if outputCount == 0 {
		return nil
	}

	outputPayload := make([]byte, 0, size)
	outputPayload = append(outputPayload, '{')
	wroteOutput := false
	for i := range childStepRuns {
		if len(childStepRuns[i].Output) == 0 {
			continue
		}
		if wroteOutput {
			outputPayload = append(outputPayload, ',')
		}
		outputPayload = appendJSONKey(outputPayload, childStepRuns[i].StepRef)
		outputPayload = append(outputPayload, ':')
		outputPayload = append(outputPayload, childStepRuns[i].Output...)
		wroteOutput = true
	}
	outputPayload = append(outputPayload, '}')
	return outputPayload
}

func appendJSONKey(dst []byte, key string) []byte {
	for i := range len(key) {
		c := key[i]
		if c < 0x20 || c == '\\' || c == '"' || c >= utf8.RuneSelf {
			quoted, _ := json.Marshal(key) //nolint:errchkjson // A string always marshals.
			return append(dst, quoted...)
		}
	}
	dst = append(dst, '"')
	dst = append(dst, key...)
	dst = append(dst, '"')
	return dst
}

func (s *StepCallback) ApproveStep(ctx context.Context, pipelineRunID, stepRef, approver string) error {
	if approver == "" {
		return refuseStep("approver is required")
	}
	return s.inRunTransition(ctx, pipelineRunID, func(ctx context.Context, s *StepCallback) error {
		return s.approveStep(ctx, pipelineRunID, stepRef, approver)
	})
}

// inRunTransition is inTransition holding the pipeline run's lock.
func (s *StepCallback) inRunTransition(ctx context.Context, pipelineRunID string, fn func(context.Context, *StepCallback) error) error {
	return s.inTransition(ctx, func(ctx context.Context, s *StepCallback) error {
		if _, err := s.store.LockPipelineRuns(ctx, []string{pipelineRunID}); err != nil {
			return fmt.Errorf("lock pipeline run: %w", err)
		}
		return fn(ctx, s)
	})
}

//nolint:cyclop,gocognit,gocyclo,maintidx // Decides an approval and writes the fenced step move; the checks stay with the write.
func (s *StepCallback) approveStep(ctx context.Context, pipelineRunID, stepRef, approver string) error {
	wc, wcErr := s.loadWfCtx(ctx, pipelineRunID)
	if wcErr != nil {
		return fmt.Errorf("load pipeline context: %w", wcErr)
	}
	scope, err := wc.scope()
	if err != nil {
		return err
	}
	stepRun, err := s.store.GetStepRunByPipelineRunAndRefScoped(ctx, scope, pipelineRunID, stepRef)
	if errors.Is(err, storepkg.ErrPipelineStepRunNotFound) || (err == nil && stepRun == nil) {
		return refuseStep("step run not found for %s", stepRef)
	}
	if err != nil {
		return fmt.Errorf("get step run: %w", err)
	}
	if stepRun.Status.IsTerminal() {
		return refuseStep("step %s is already in terminal state", stepRef)
	}

	approval, err := s.store.GetPipelineStepApprovalByStepRunIDScoped(ctx, scope, stepRun.ID)
	if err != nil {
		return fmt.Errorf("get pipeline step approval: %w", err)
	}
	if approval == nil {
		return refuseStep("approval not found for step %s", stepRef)
	}
	if approval.Status != domain.ApprovalStatusPending {
		return refuseStep("approval for step %s is already %s", stepRef, approval.Status)
	}

	// Empty approvers list means any authenticated user can approve (e.g. cost gates).
	if len(approval.Approvers) > 0 && !slices.Contains(approval.Approvers, approver) {
		return refuseStep("approver %s is not allowed for step %s", approver, stepRef)
	}

	now := time.Now()
	if err := s.store.UpdatePipelineStepApproval(ctx, approval.ID, domain.ApprovalStatusApproved, approver, &now, ""); err != nil {
		return fmt.Errorf("update approval: %w", stepMovedError(stepRef, err))
	}
	// The step moves from the status this call read. A skip, a timeout, or a
	// second approval that moved it first makes this a conflict, not an
	// overwrite, so the step's dependents are started once.
	if err := s.store.UpdateStepRunStatusFrom(ctx, stepRun.ID, stepRun.Status, domain.StepCompleted, map[string]any{fieldFinishedAt: now}); err != nil {
		return fmt.Errorf("complete approval step run: %w", stepMovedError(stepRef, err))
	}
	previous, startedAt := stepRun.Status, stepRun.StartedAt
	s.after(ctx, func(ctx context.Context) {
		recordPipelineStepTransition(ctx, string(previous), string(domain.StepCompleted))
		recordPipelineDurableWait(ctx, startedAt, now)
	})

	// Sync parallel event trigger (if exists), non-fatal.
	trigger, getErr := s.store.GetEventTriggerByStepRunIDScoped(ctx, scope, stepRun.ID)
	triggerWaiting := getErr == nil && trigger != nil && trigger.Status == domain.EventTriggerStatusWaiting
	if triggerWaiting {
		if syncErr := s.store.UpdateEventTriggerStatus(ctx, trigger.ID, domain.EventTriggerStatusReceived, nil, &now, ""); syncErr != nil {
			s.logger.Warn("failed to sync event trigger for approval (non-fatal)", "step_run_id", stepRun.ID, "error", syncErr)
		}
	}

	stepRun.Status = domain.StepCompleted
	s.recordStepDuration(ctx, wc, *stepRun, now)

	if err := s.recordApproval(ctx, wc.run, stepRun, approval, approver, "pipeline.step.approved", "approved", ""); err != nil {
		return err
	}

	s.notifyApprovalDecided(ctx, wc.run, map[string]any{
		keyApprovalID:    approval.ID,
		keyDecision:      "approved",
		keyPipelineRunID: wc.run.ID,
		keyPipelineID:    wc.run.PipelineID,
		keyStepRef:       stepRun.StepRef,
		"approved_by":    approver,
		"approved_at":    now,
	})

	if err := s.finishSteps(ctx, []finishedStep{{wc: wc, step: *stepRun, from: stepRun.Status}}); err != nil {
		return fmt.Errorf("advance after approval for step %s: %w", stepRef, err)
	}
	return nil
}

func (s *StepCallback) recordStepDuration(ctx context.Context, wc *wfCtx, step domain.PipelineStepRun, finishedAt time.Time) {
	kind := pipelineStepKind(wc, &step)
	s.after(ctx, func(ctx context.Context) {
		recordPipelineStepDuration(ctx, kind, pipelineStepOutcome(step.Status), step.StartedAt, finishedAt)
	})
}

func (s *StepCallback) notifyApprovalDecided(ctx context.Context, wfRun *domain.PipelineRun, payload map[string]any) {
	if s.engine == nil {
		return
	}
	engine := s.engine.outside()
	s.after(ctx, func(ctx context.Context) {
		engine.enqueueApprovalNotification(ctx, wfRun, domain.NotificationEventApprovalCompleted, payload)
	})
}

func (s *StepCallback) SkipStep(ctx context.Context, pipelineRunID, stepRef, reason, actor string) error {
	return s.inRunTransition(ctx, pipelineRunID, func(ctx context.Context, s *StepCallback) error {
		return s.skipStep(ctx, pipelineRunID, stepRef, reason, actor)
	})
}

//nolint:cyclop,gocognit,gocyclo,maintidx // Writes a fenced step move and advances the run in one transition.
func (s *StepCallback) skipStep(ctx context.Context, pipelineRunID, stepRef, reason, actor string) error {
	wc, wcErr := s.loadWfCtx(ctx, pipelineRunID)
	if wcErr != nil {
		return fmt.Errorf("load pipeline context: %w", wcErr)
	}
	scope, err := wc.scope()
	if err != nil {
		return err
	}
	stepRun, err := s.store.GetStepRunByPipelineRunAndRefScoped(ctx, scope, pipelineRunID, stepRef)
	if errors.Is(err, storepkg.ErrPipelineStepRunNotFound) || (err == nil && stepRun == nil) {
		return refuseStep("step run not found for %s", stepRef)
	}
	if err != nil {
		return fmt.Errorf("get step run: %w", err)
	}
	if !isPendingOrWaitingStepStatus(stepRun.Status) {
		return refuseStep("cannot skip step in %s status", stepRun.Status)
	}

	now := time.Now()

	// Reject any pending approval before marking the step as skipped: if the
	// rejection fails the step stays as it was and the caller can retry.
	approval, aprErr := s.store.GetPipelineStepApprovalByStepRunIDScoped(ctx, scope, stepRun.ID)
	if aprErr != nil {
		return fmt.Errorf("get pipeline step approval: %w", aprErr)
	}
	if approval != nil && approval.Status == domain.ApprovalStatusPending {
		rejectedBy := actor
		if rejectedBy == "" {
			rejectedBy = "skip"
		}
		if updErr := s.store.UpdatePipelineStepApproval(ctx, approval.ID, domain.ApprovalStatusRejected, rejectedBy, &now, reason); updErr != nil {
			return fmt.Errorf("reject approval on skip: %w", stepMovedError(stepRef, updErr))
		}
		if err := s.recordApproval(ctx, wc.run, stepRun, approval, actor, "pipeline.step.rejected", "rejected", reason); err != nil {
			return err
		}
		s.notifyApprovalDecided(ctx, wc.run, map[string]any{
			keyApprovalID:    approval.ID,
			keyDecision:      "rejected",
			keyPipelineRunID: wc.run.ID,
			keyPipelineID:    wc.run.PipelineID,
			keyStepRef:       stepRun.StepRef,
			"rejected_by":    rejectedBy,
			"rejected_at":    now,
			"reason":         reason,
		})
	}

	fields := map[string]any{fieldFinishedAt: now}
	if reason != "" {
		fields[fieldError] = reason
	}
	if err := s.store.UpdateStepRunStatusFrom(ctx, stepRun.ID, stepRun.Status, domain.StepSkipped, fields); err != nil {
		return fmt.Errorf("skip step: %w", stepMovedError(stepRef, err))
	}
	previous := stepRun.Status
	s.after(ctx, func(ctx context.Context) {
		recordPipelineStepTransition(ctx, string(previous), string(domain.StepSkipped))
	})
	stepRun.Status = domain.StepSkipped
	s.recordStepDuration(ctx, wc, *stepRun, now)

	if err := s.finishSteps(ctx, []finishedStep{{wc: wc, step: *stepRun, from: stepRun.Status}}); err != nil {
		return fmt.Errorf("advance after skip: %w", err)
	}
	return nil
}

func (s *StepCallback) ForceCompleteStep(ctx context.Context, pipelineRunID, stepRef string, result json.RawMessage) error {
	return s.inRunTransition(ctx, pipelineRunID, func(ctx context.Context, s *StepCallback) error {
		return s.forceCompleteStep(ctx, pipelineRunID, stepRef, result)
	})
}

func (s *StepCallback) forceCompleteStep(ctx context.Context, pipelineRunID, stepRef string, result json.RawMessage) error {
	wc, wcErr := s.loadWfCtx(ctx, pipelineRunID)
	if wcErr != nil {
		return fmt.Errorf("load pipeline context: %w", wcErr)
	}
	scope, err := wc.scope()
	if err != nil {
		return err
	}
	stepRun, err := s.store.GetStepRunByPipelineRunAndRefScoped(ctx, scope, pipelineRunID, stepRef)
	if errors.Is(err, storepkg.ErrPipelineStepRunNotFound) || (err == nil && stepRun == nil) {
		return refuseStep("step run not found for %s", stepRef)
	}
	if err != nil {
		return fmt.Errorf("get step run: %w", err)
	}
	if !isPendingOrWaitingStepStatus(stepRun.Status) {
		return refuseStep("cannot force-complete step in %s status", stepRun.Status)
	}

	now := time.Now()
	fields := map[string]any{fieldFinishedAt: now}
	if len(result) > 0 {
		fields["output"] = result
	}
	if err := s.setStepRunStatus(ctx, wc.run.ProjectID, stepRun.ID, domain.StepCompleted, fields); err != nil {
		return fmt.Errorf("force-complete step: %w", err)
	}
	previous := stepRun.Status
	s.after(ctx, func(ctx context.Context) {
		recordPipelineStepTransition(ctx, string(previous), string(domain.StepCompleted))
	})
	stepRun.Status = domain.StepCompleted
	stepRun.Output = result
	s.recordStepDuration(ctx, wc, *stepRun, now)

	if err := s.finishSteps(ctx, []finishedStep{{wc: wc, step: *stepRun, from: stepRun.Status}}); err != nil {
		return fmt.Errorf("advance after force-complete: %w", err)
	}
	return nil
}

func isPendingOrWaitingStepStatus(status domain.StepRunStatus) bool {
	switch status {
	case domain.StepPending, domain.StepWaiting:
		return true
	default:
		return false
	}
}

// ResumePipelineRun puts a paused run back to running, requeues the job runs the
// pause stopped and starts the steps that became ready, in one transaction.
func (s *StepCallback) ResumePipelineRun(ctx context.Context, pipelineRunID string) error {
	var requeued int64
	err := s.inRunTransition(ctx, pipelineRunID, func(ctx context.Context, s *StepCallback) error {
		wc, err := s.loadWfCtx(ctx, pipelineRunID)
		if err != nil {
			return fmt.Errorf("load pipeline context: %w", err)
		}
		if wc.run.Status != domain.WfStatusPaused {
			return fmt.Errorf("%w: %s", domain.ErrPipelineRunNotPaused, pipelineRunID)
		}
		if err := s.setPipelineRunStatus(ctx, wc.run.ProjectID, wc.run.ID, domain.WfStatusPaused, domain.WfStatusRunning, nil); err != nil {
			return fmt.Errorf("resume pipeline run: %w", err)
		}
		wc.run.Status = domain.WfStatusRunning

		// The job runs the pause stopped go back on the queue.
		if requeued, err = s.engine.queue.RequeuePausedJobRuns(ctx, pipelineRunID); err != nil {
			return fmt.Errorf("requeue paused job runs: %w", err)
		}
		if err := s.startAllReady(ctx, wc); err != nil {
			return fmt.Errorf("schedule runnable steps: %w", err)
		}
		return nil
	})
	if err != nil {
		return err
	}
	if requeued > 0 {
		s.logger.Info("requeued paused job runs on resume",
			"pipeline_run_id", pipelineRunID, "count", requeued)
	}
	return nil
}

// ReconcilePipelineRun repairs a running pipeline run that has nothing to move
// it: it counts every final step not counted yet, starts the steps that are
// ready, and closes the run when every step is final. It is safe to repeat,
// because a step is counted once and a started step is never started again. A
// paused or final run is left alone.
//
//nolint:gocognit // The repair path of a stuck pipeline run; it stays whole.
func (s *StepCallback) ReconcilePipelineRun(ctx context.Context, pipelineRunID string) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "pipeline.ReconcilePipelineRun")
	defer span.End()

	return s.inRunTransition(ctx, pipelineRunID, func(ctx context.Context, s *StepCallback) error {
		wc, err := s.loadWfCtx(ctx, pipelineRunID)
		if err != nil {
			return err
		}
		if pipelineProgressionShouldStop(wc.run) {
			return nil
		}
		scope, err := wc.scope()
		if err != nil {
			return err
		}
		uncounted, err := s.store.ListUncountedStepRunsScoped(ctx, scope, pipelineRunID)
		if err != nil {
			return fmt.Errorf("list uncounted step runs: %w", err)
		}
		finished := make([]finishedStep, len(uncounted))
		for i := range uncounted {
			finished[i] = finishedStep{wc: wc, step: uncounted[i], from: uncounted[i].Status}
		}
		if err := s.finishSteps(ctx, finished); err != nil {
			return fmt.Errorf("reconcile pipeline run %s: %w", pipelineRunID, err)
		}
		if pipelineProgressionShouldStop(wc.run) {
			return nil
		}
		if err := s.startAllReady(ctx, wc); err != nil {
			return fmt.Errorf("reconcile pipeline run %s: %w", pipelineRunID, err)
		}
		return s.checkPipelineCompletion(ctx, pipelineRunID, wc)
	})
}

func effectiveResourceClass(v string) string {
	if v == "" {
		return defaultResourceClass
	}
	return v
}

func hasResourceClassCapacity(running map[string]int, class string) bool {
	resolved := effectiveResourceClass(class)
	limit := 50
	switch resolved {
	case "medium":
		limit = 20
	case "large":
		limit = 5
	case defaultResourceClass:
	default:
		resolved = defaultResourceClass
	}
	return running[resolved] < limit
}

// prefetchStepOutputs batches all dependency output fetches into one query.
func (s *StepCallback) prefetchStepOutputs(
	ctx context.Context,
	scope storepkg.ProjectScope,
	pipelineRunID string,
	runnableStepRuns []domain.PipelineStepRun,
	stepByRef map[string]domain.PipelineStep,
) (map[string]json.RawMessage, error) {
	allDeps := make(map[string]struct{})
	for i := range runnableStepRuns {
		sr := &runnableStepRuns[i]
		if sr.Status.IsTerminal() || sr.Status == domain.StepRunning {
			continue
		}
		if stepDef, ok := stepByRef[sr.StepRef]; ok {
			for _, dep := range stepDef.DependsOn {
				allDeps[dep] = struct{}{}
			}
		}
	}
	if len(allDeps) == 0 {
		return nil, nil //nolint:nilnil // No step waits on a parent, and a nil map reads as empty.
	}
	depRefs := make([]string, 0, len(allDeps))
	for dep := range allDeps {
		depRefs = append(depRefs, dep)
	}
	outputs, err := s.store.GetStepOutputsScoped(ctx, scope, pipelineRunID, depRefs)
	if err != nil {
		return nil, fmt.Errorf("prefetch step outputs: %w", err)
	}
	return outputs, nil
}

func recordStepQueueDuration(ctx context.Context, createdAt time.Time) {
	if stepQueueDuration == nil || createdAt.IsZero() {
		return
	}
	if qd := time.Since(createdAt).Seconds(); qd > 0 {
		stepQueueDuration.Record(ctx, qd)
	}
}
