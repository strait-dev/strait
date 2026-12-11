package workflow

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"time"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/telemetry"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel"
)

type retryReadyStep struct {
	stepRun *domain.WorkflowStepRun
	step    *domain.WorkflowStep
}

// retryStepRuns builds the step runs of a retry: the steps that completed in the
// original run keep their output and the others start over. ready holds those
// that need no step still to run.
func retryStepRuns(
	workflowRunID string,
	steps []domain.WorkflowStep,
	completed map[string]domain.WorkflowStepRun,
	now time.Time,
) (stepRuns []domain.WorkflowStepRun, ready []retryReadyStep) {
	stepRuns = make([]domain.WorkflowStepRun, len(steps))
	for i := range steps {
		step := &steps[i]
		sr := &stepRuns[i]
		*sr = domain.WorkflowStepRun{
			ID:             uuid.Must(uuid.NewV7()).String(),
			WorkflowRunID:  workflowRunID,
			WorkflowStepID: step.ID,
			StepRef:        step.StepRef,
			DepsRequired:   len(step.DependsOn),
		}

		if original, ok := completed[step.StepRef]; ok {
			finished := now
			sr.Status = domain.StepCompleted
			sr.DepsCompleted = len(step.DependsOn)
			sr.Output = cloneRaw(original.Output)
			sr.StartedAt, sr.FinishedAt = &finished, &finished
			sr.Counted = true
			continue
		}

		// The pre-completed parents already count.
		for _, dep := range step.DependsOn {
			if _, ok := completed[dep]; ok {
				sr.DepsCompleted++
			}
		}
		if sr.DepsCompleted == len(step.DependsOn) {
			sr.Status = domain.StepPending
			ready = append(ready, retryReadyStep{stepRun: sr, step: step})
		} else {
			sr.Status = domain.StepWaiting
		}
	}
	return stepRuns, ready
}

// retryDefinition returns the steps the original run executed and the snapshot
// that holds them. A snapshot leaves out the steps the trigger disabled; a run
// without one executed its version.
func (e *WorkflowEngine) retryDefinition(
	ctx context.Context,
	scope store.ProjectScope,
	original *domain.WorkflowRun,
) ([]domain.WorkflowStep, string, error) {
	if original.WorkflowSnapshotID != "" {
		snapshot, err := e.store.GetWorkflowSnapshotScoped(ctx, scope, original.WorkflowSnapshotID)
		switch {
		case errors.Is(err, store.ErrWorkflowSnapshotNotFound):
		case err != nil:
			return nil, "", fmt.Errorf("get workflow snapshot: %w", err)
		default:
			parsed, err := store.ParseSnapshotDefinition(snapshot.Definition)
			if err != nil {
				return nil, "", fmt.Errorf("parse workflow snapshot: %w", err)
			}
			return parsed.Steps, snapshot.ID, nil
		}
	}
	steps, err := e.listStepsByWorkflowVersion(ctx, original.ProjectID, original.WorkflowID, original.WorkflowVersion)
	if err != nil {
		return nil, "", fmt.Errorf("list workflow steps: %w", err)
	}
	return steps, "", nil
}

// newRetryRun is a new run with the definition, tags, payload and trace of the
// original. The run timeout is the workflow's current one.
func newRetryRun(
	ctx context.Context,
	wf *domain.Workflow,
	original *domain.WorkflowRun,
	snapshotID string,
) *domain.WorkflowRun {
	then := *wf
	then.Version = original.WorkflowVersion
	then.VersionID = original.WorkflowVersionID
	then.MaxParallelSteps = original.MaxParallelSteps
	then.Tags = nil
	run := newWorkflowRun(ctx, &then, original.WorkflowID, original.ProjectID, cloneRaw(original.Payload),
		domain.TriggerRetry, "", "", &domain.WorkflowSnapshot{ID: snapshotID}, original.Tags)
	run.RetryOfRunID = original.ID
	if len(original.TraceContext) > 0 {
		run.TraceContext = maps.Clone(original.TraceContext)
	}
	return run
}

// RetryWorkflowRun creates a new workflow run that replays from the first failed step.
// Steps that completed successfully in the original run are copied as-is (pre-completed),
// while the failed step and all downstream steps are re-executed from scratch. The new
// run, its step runs, their state and the first job runs are stored in one transaction.
func (e *WorkflowEngine) RetryWorkflowRun(
	ctx context.Context,
	originalRunID string,
) (*domain.WorkflowRun, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "workflow.RetryWorkflowRun")
	defer span.End()
	telemetry.AddSentryBreadcrumb(ctx, "workflow.state", "workflow retry requested", map[string]any{
		"original_workflow_run_id": originalRunID,
	})

	origRun, err := e.store.GetWorkflowRun(ctx, originalRunID)
	if err != nil {
		return nil, fmt.Errorf("get original workflow run: %w", err)
	}
	if origRun == nil {
		return nil, fmt.Errorf("original workflow run not found: %s", originalRunID)
	}
	if !origRun.Status.IsTerminal() {
		return nil, fmt.Errorf("cannot retry workflow run %s: status is %s (must be terminal)", originalRunID, origRun.Status)
	}

	scope, err := projectScopeOf(origRun.ProjectID)
	if err != nil {
		return nil, err
	}
	wf, err := e.store.GetWorkflowScoped(ctx, scope, origRun.WorkflowID)
	if err != nil {
		return nil, fmt.Errorf("get workflow: %w", err)
	}
	if wf == nil {
		return nil, fmt.Errorf("workflow not found: %s", origRun.WorkflowID)
	}
	if !wf.Enabled {
		return nil, fmt.Errorf("%w: %s", domain.ErrWorkflowDisabled, origRun.WorkflowID)
	}

	steps, snapshotID, err := e.retryDefinition(ctx, scope, origRun)
	if err != nil {
		return nil, err
	}
	if err := ValidateDAG(steps); err != nil {
		return nil, fmt.Errorf("validate workflow dag: %w", err)
	}

	origStepRuns, err := e.store.ListStepRunsByWorkflowRunScoped(ctx, scope, originalRunID, 10000, nil)
	if err != nil {
		return nil, fmt.Errorf("list original step runs: %w", err)
	}
	completed := make(map[string]domain.WorkflowStepRun, len(origStepRuns))
	for _, sr := range origStepRuns {
		if sr.Status == domain.StepCompleted {
			completed[sr.StepRef] = sr
		}
	}

	var wfRun *domain.WorkflowRun
	var readyCount int
	err = e.inTransition(ctx, func(ctx context.Context, e *WorkflowEngine) error {
		now := time.Now()
		wfRun = newRetryRun(ctx, wf, origRun, snapshotID)
		stepRuns, ready := retryStepRuns(wfRun.ID, steps, completed, now)
		readyCount = len(ready)

		// A retry is a new run, so it takes a place under the run limit.
		if err := startWorkflowRun(ctx, e.store, wfRun, stepRuns, now, wf.MaxConcurrentRuns); err != nil {
			return fmt.Errorf("start retry workflow run: %w", err)
		}
		wfRun.Status = domain.WfStatusRunning
		wfRun.StartedAt = &now
		e.after(ctx, func(ctx context.Context) { recordWorkflowActiveRunDelta(ctx, wfRun.ProjectID, 1) })

		// The state the completed steps left behind goes with their output.
		for _, sr := range origStepRuns {
			if sr.Status != domain.StepCompleted || sr.JobRunID == "" {
				continue
			}
			if err := e.store.CopyRunState(ctx, sr.JobRunID, wfRun.ID); err != nil {
				return fmt.Errorf("copy run state of step %s: %w", sr.StepRef, err)
			}
		}

		return e.startRetryReadySteps(ctx, wfRun, ready)
	})
	if err != nil {
		return nil, err
	}

	telemetry.AddSentryBreadcrumb(ctx, "workflow.state", "workflow retry started", map[string]any{
		"workflow_id":              wfRun.WorkflowID,
		"workflow_run_id":          wfRun.ID,
		"project_id":               wfRun.ProjectID,
		"original_workflow_run_id": originalRunID,
		"root_count":               readyCount,
	})
	return wfRun, nil
}

func (e *WorkflowEngine) startRetryReadySteps(ctx context.Context, wfRun *domain.WorkflowRun, ready []retryReadyStep) error {
	if len(ready) == 0 {
		return nil
	}
	return e.inTransition(ctx, func(ctx context.Context, e *WorkflowEngine) error {
		if _, err := e.store.LockWorkflowRuns(ctx, []string{wfRun.ID}); err != nil {
			return fmt.Errorf("lock retry workflow run: %w", err)
		}
		var jobs []jobStepStart
		runningStarts := 0
		for _, root := range ready {
			if wfRun.MaxParallelSteps > 0 && runningStarts >= wfRun.MaxParallelSteps {
				if err := e.setStepRunStatus(ctx, wfRun.ProjectID, root.stepRun.ID, domain.StepWaiting, nil); err != nil {
					return fmt.Errorf("set retry step waiting %s: %w", root.step.StepRef, err)
				}
				root.stepRun.Status = domain.StepWaiting
				continue
			}

			// Build parent outputs payload from pre-completed steps.
			var parentOutputsPayload json.RawMessage
			if len(root.step.DependsOn) > 0 {
				scope, err := projectScopeOf(wfRun.ProjectID)
				if err != nil {
					return err
				}
				outputs, err := e.store.GetStepOutputsScoped(ctx, scope, wfRun.ID, root.step.DependsOn)
				if err != nil {
					return fmt.Errorf("get step outputs for retry %s: %w", root.step.StepRef, err)
				}
				payload, err := json.Marshal(outputs)
				if err != nil {
					return fmt.Errorf("marshal parent outputs for retry %s: %w", root.step.StepRef, err)
				}
				parentOutputsPayload = payload
			}

			running, err := e.startOrCollect(ctx, root.stepRun, root.step, wfRun, parentOutputsPayload, &jobs)
			if err != nil {
				return fmt.Errorf("start retry step %s: %w", root.step.StepRef, err)
			}
			if running {
				runningStarts++
			}
		}
		return e.startJobSteps(ctx, jobs)
	})
}

// applyStepOverrides filters steps based on trigger-time overrides.
// Steps whose step_ref appears in overrides with enabled=false are removed.
// Remaining steps have their depends_on lists pruned of any removed refs.
// Returns an error if an override references a non-existent step_ref.
func applyStepOverrides(steps []domain.WorkflowStep, overrides []domain.StepOverride) ([]domain.WorkflowStep, error) {
	if len(overrides) == 0 {
		return steps, nil
	}
	if len(overrides) == 1 {
		override := overrides[0]
		if !override.Enabled {
			return applySingleDisabledStepOverride(steps, override.StepRef)
		}
		if !stepRefExists(steps, override.StepRef) {
			return nil, fmt.Errorf("step override references unknown step_ref %q", override.StepRef)
		}
		return steps, nil
	}

	return applyStepOverridesFiltered(steps, overrides)
}

func applyStepOverridesFiltered(steps []domain.WorkflowStep, overrides []domain.StepOverride) ([]domain.WorkflowStep, error) {
	var disabledRefs []string
	var disabledSet map[string]struct{}
	if len(overrides) <= 8 {
		for _, o := range overrides {
			if !stepRefExists(steps, o.StepRef) {
				return nil, fmt.Errorf("step override references unknown step_ref %q", o.StepRef)
			}
			if !o.Enabled {
				disabledRefs = append(disabledRefs, o.StepRef)
			}
		}
	} else {
		knownRefs := make(map[string]struct{}, len(steps))
		for _, s := range steps {
			knownRefs[s.StepRef] = struct{}{}
		}
		disabledSet = make(map[string]struct{})

		for _, o := range overrides {
			if _, ok := knownRefs[o.StepRef]; !ok {
				return nil, fmt.Errorf("step override references unknown step_ref %q", o.StepRef)
			}
			if !o.Enabled {
				disabledSet[o.StepRef] = struct{}{}
			}
		}
	}

	disabledCount := len(disabledRefs)
	if disabledSet != nil {
		disabledCount = len(disabledSet)
	}
	if disabledCount == 0 {
		return steps, nil
	}
	if disabledSet == nil && len(disabledRefs) > 2 {
		disabledSet = make(map[string]struct{}, len(disabledRefs))
		for _, ref := range disabledRefs {
			disabledSet[ref] = struct{}{}
		}
		disabledRefs = nil
	}
	if disabledSet == nil && len(disabledRefs) == 1 {
		return applySingleDisabledStepOverride(steps, disabledRefs[0])
	}

	// Filter out disabled steps and prune depends_on.
	filteredCap := max(len(steps)-disabledCount, 0)
	filtered := make([]domain.WorkflowStep, 0, filteredCap)
	for i := range steps {
		s := steps[i]
		if stepRefDisabled(disabledRefs, disabledSet, s.StepRef) {
			continue
		}

		if len(s.DependsOn) > 0 {
			removeAt := -1
			for depIdx, dep := range s.DependsOn {
				if stepRefDisabled(disabledRefs, disabledSet, dep) {
					removeAt = depIdx
					break
				}
			}
			if removeAt >= 0 {
				pruned := make([]string, 0, len(s.DependsOn)-1)
				pruned = append(pruned, s.DependsOn[:removeAt]...)
				for _, dep := range s.DependsOn[removeAt+1:] {
					if !stepRefDisabled(disabledRefs, disabledSet, dep) {
						pruned = append(pruned, dep)
					}
				}
				s.DependsOn = pruned
			}
		}

		filtered = append(filtered, s)
	}

	if len(filtered) == 0 {
		return nil, fmt.Errorf("all steps disabled by overrides")
	}

	return filtered, nil
}

func applySingleDisabledStepOverride(steps []domain.WorkflowStep, disabledRef string) ([]domain.WorkflowStep, error) {
	if len(steps) == 1 && steps[0].StepRef == disabledRef {
		return nil, fmt.Errorf("all steps disabled by overrides")
	}

	disabledIdx := -1
	for i := range steps {
		if steps[i].StepRef == disabledRef {
			disabledIdx = i
			break
		}
	}
	if disabledIdx < 0 {
		return nil, fmt.Errorf("step override references unknown step_ref %q", disabledRef)
	}

	filtered := make([]domain.WorkflowStep, len(steps)-1)
	copy(filtered, steps[:disabledIdx])
	copy(filtered[disabledIdx:], steps[disabledIdx+1:])

	for i := range filtered {
		s := &filtered[i]
		if len(s.DependsOn) > 0 {
			removeAt := -1
			for depIdx, dep := range s.DependsOn {
				if dep == disabledRef {
					removeAt = depIdx
					break
				}
			}
			if removeAt >= 0 {
				pruned := make([]string, 0, len(s.DependsOn)-1)
				pruned = append(pruned, s.DependsOn[:removeAt]...)
				pruned = append(pruned, s.DependsOn[removeAt+1:]...)
				s.DependsOn = pruned
			}
		}
	}

	return filtered, nil
}

func stepRefExists(steps []domain.WorkflowStep, ref string) bool {
	for i := range steps {
		if steps[i].StepRef == ref {
			return true
		}
	}
	return false
}

func stepRefDisabled(disabledRefs []string, disabledSet map[string]struct{}, ref string) bool {
	if disabledSet != nil {
		_, ok := disabledSet[ref]
		return ok
	}
	return slices.Contains(disabledRefs, ref)
}
