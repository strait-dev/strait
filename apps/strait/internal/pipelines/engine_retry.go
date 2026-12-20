package pipelines

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"time"

	"github.com/google/uuid"
	"github.com/samber/lo"
	"go.opentelemetry.io/otel"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/telemetry"
)

// retryStepRuns builds the step runs of a retry: the steps in completed, which ended in the original
// run, keep their output and the others start over, pending when they need no step still to run.
func retryStepRuns(
	pipelineRunID string,
	steps []domain.PipelineStep,
	completed map[string]domain.PipelineStepRun,
	now time.Time,
) []domain.PipelineStepRun {
	stepRuns := make([]domain.PipelineStepRun, len(steps))
	for i := range steps {
		step := &steps[i]
		sr := &stepRuns[i]
		// The end of a step counts once for a dependent that names it twice.
		dependsOn := lo.Uniq(step.DependsOn)
		*sr = domain.PipelineStepRun{
			ID:             uuid.Must(uuid.NewV7()).String(),
			PipelineRunID:  pipelineRunID,
			PipelineStepID: step.ID,
			StepRef:        step.StepRef,
			DepsRequired:   len(dependsOn),
		}

		if original, ok := completed[step.StepRef]; ok {
			finished := now
			sr.Status = domain.StepCompleted
			sr.DepsCompleted = len(dependsOn)
			sr.Output = cloneRaw(original.Output)
			if original.OutputRef != nil {
				sr.OutputRef, sr.OutputFrom = new(*original.OutputRef), original.ID
			}
			sr.StartedAt, sr.FinishedAt = &finished, &finished
			sr.Counted = true
			continue
		}

		// The pre-completed parents already count.
		for _, dep := range dependsOn {
			if _, ok := completed[dep]; ok {
				sr.DepsCompleted++
			}
		}
		if sr.DepsCompleted == len(dependsOn) {
			sr.Status = domain.StepPending
		} else {
			sr.Status = domain.StepWaiting
		}
	}
	return stepRuns
}

// retryDefinition returns the steps the original run executed: those of its version, less the ones its
// trigger turned off.
func (e *PipelineEngine) retryDefinition(ctx context.Context, original *domain.PipelineRun) ([]domain.PipelineStep, error) {
	steps, err := e.listStepsByPipelineVersion(ctx, original.ProjectID, original.PipelineID, original.PipelineVersion)
	if err != nil {
		return nil, fmt.Errorf("list pipeline steps: %w", err)
	}
	if steps, err = ApplyNewRunOverrides(steps, original.StepOverrides); err != nil {
		return nil, fmt.Errorf("apply step overrides: %w", err)
	}
	return steps, nil
}

// newRetryRun is a new run with the definition, tags, payload and trace of the
// original. The run timeout is the pipeline's current one.
func newRetryRun(
	ctx context.Context,
	wf *domain.Pipeline,
	original *domain.PipelineRun,
) *domain.PipelineRun {
	then := *wf
	then.Version = original.PipelineVersion
	then.VersionID = original.PipelineVersionID
	then.MaxParallelSteps = original.MaxParallelSteps
	then.Tags = nil
	run := newPipelineRun(ctx, &then, original.PipelineID, original.ProjectID, cloneRaw(original.Payload),
		domain.TriggerRetry, "", "", original.StepOverrides, original.Tags)
	run.RetryOfRunID = original.ID
	if len(original.TraceContext) > 0 {
		run.TraceContext = maps.Clone(original.TraceContext)
	}
	return run
}

// RetryPipelineRun makes a new run linked to a final one. The steps that completed are taken over with
// their results and every other step runs again. The original run does not change.
//
// While the original run is being undone the new run is stored and waits: both use the same names in the
// world, so the undo would take back the new work. The undo starts it when it ends, and the timeout
// of the new run counts from then.
func (e *PipelineEngine) RetryPipelineRun(ctx context.Context, originalRunID string) (*domain.PipelineRun, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "pipeline.RetryPipelineRun")
	defer span.End()

	return e.retryRun(ctx, originalRunID, func([]domain.PipelineStep, map[string]domain.PipelineStepRun) ([]string, error) {
		return nil, nil
	})
}

// RetryPipelineStep is RetryPipelineRun that also runs the named step again. It refuses a step that a
// completed step depends on, because that one already ran on its result.
func (e *PipelineEngine) RetryPipelineStep(ctx context.Context, originalRunID, stepRef string) (*domain.PipelineRun, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "pipeline.RetryPipelineStep")
	defer span.End()

	return e.retryRun(ctx, originalRunID, func(steps []domain.PipelineStep, completed map[string]domain.PipelineStepRun) ([]string, error) {
		if !stepRefExists(steps, stepRef) {
			return nil, retryRefused("step %s is not in this pipeline run", stepRef)
		}
		for _, dependent := range dependentsByRef(steps)[stepRef] {
			if _, ran := completed[dependent]; ran {
				return nil, retryRefused("step %s already ran on the result of %s: replay the steps from %s instead", dependent, stepRef, stepRef)
			}
		}
		return []string{stepRef}, nil
	})
}

// ReplayPipelineSteps is RetryPipelineRun that also runs the named step and every step after it again.
func (e *PipelineEngine) ReplayPipelineSteps(ctx context.Context, originalRunID, stepRef string) (*domain.PipelineRun, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "pipeline.ReplayPipelineSteps")
	defer span.End()

	return e.retryRun(ctx, originalRunID, func(steps []domain.PipelineStep, _ map[string]domain.PipelineStepRun) ([]string, error) {
		if !stepRefExists(steps, stepRef) {
			return nil, retryRefused("step %s is not in this pipeline run", stepRef)
		}
		return append(descendants(dependentsByRef(steps), stepRef), stepRef), nil
	})
}

// ReplayPipelineRun is RetryPipelineRun that runs every step again, also those that completed.
func (e *PipelineEngine) ReplayPipelineRun(ctx context.Context, originalRunID string) (*domain.PipelineRun, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "pipeline.ReplayPipelineRun")
	defer span.End()

	return e.retryRun(ctx, originalRunID, func(steps []domain.PipelineStep, _ map[string]domain.PipelineStepRun) ([]string, error) {
		return lo.Map(steps, func(step domain.PipelineStep, _ int) string { return step.StepRef }), nil
	})
}

// retryRefused is the error of a retry or replay that the state of the run does not allow.
func retryRefused(format string, args ...any) error {
	return fmt.Errorf("%w: %s", domain.ErrRetryRefused, fmt.Sprintf(format, args...))
}

// undoneRefs are the steps an undo of the run takes back, with every step that ran on their results.
// Which steps the undo will reach is not known while it waits, so every step with an undo job counts.
func undoneRefs(steps []domain.PipelineStep) []string {
	dependents := dependentsByRef(steps)
	var refs []string
	for i := range steps {
		if steps[i].CompensationJobID != "" {
			refs = append(append(refs, steps[i].StepRef), descendants(dependents, steps[i].StepRef)...)
		}
	}
	return refs
}

// undoToWaitFor returns the run whose undo has to end before a retry of original may start, if any. It
// takes the lock of original, so no undo of it starts after this, and fills in its undo state. A
// retry that never started itself waits for an older run, and so does the retry of it.
func (e *PipelineEngine) undoToWaitFor(ctx context.Context, original *domain.PipelineRun) (string, error) {
	ids := []string{original.ID}
	if original.Held() {
		ids = append(ids, original.WaitsForUndoOf)
	}
	locked, err := e.store.LockPipelineRuns(ctx, ids)
	if err != nil {
		return "", fmt.Errorf("lock original pipeline run: %w", err)
	}
	waitsFor := ""
	for i := range locked {
		run := &locked[i]
		if run.ID == original.ID {
			original.UndoState = run.UndoState
		}
		// The older run wins: a retry that never started leaves nothing to undo.
		if run.UndoState == domain.UndoRunning && (waitsFor == "" || run.ID != original.ID) {
			waitsFor = run.ID
		}
	}
	return waitsFor, nil
}

// retryRun creates the linked run of a retry or replay. again names the steps to run again besides those
// that did not complete. The new run, its step runs, their state and the first job runs are stored in one
// transaction.
//
//nolint:cyclop,gocognit,gocyclo,maintidx // Creates the retry run and carries completed state in one transaction.
func (e *PipelineEngine) retryRun(
	ctx context.Context,
	originalRunID string,
	again func([]domain.PipelineStep, map[string]domain.PipelineStepRun) ([]string, error),
) (*domain.PipelineRun, error) {
	telemetry.AddSentryBreadcrumb(ctx, "pipeline.state", "pipeline retry requested", map[string]any{
		"original_pipeline_run_id": originalRunID,
	})

	origRun, err := e.store.GetPipelineRun(ctx, originalRunID)
	if err != nil {
		return nil, fmt.Errorf("get original pipeline run: %w", err)
	}
	if origRun == nil {
		return nil, fmt.Errorf("original pipeline run not found: %s", originalRunID)
	}
	if !origRun.Status.IsTerminal() {
		return nil, retryRefused("pipeline run %s is %s and only a run that ended can be retried", originalRunID, origRun.Status)
	}

	scope, err := projectScopeOf(origRun.ProjectID)
	if err != nil {
		return nil, err
	}
	wf, err := e.store.GetPipelineScoped(ctx, scope, origRun.PipelineID)
	if err != nil {
		return nil, fmt.Errorf("get pipeline: %w", err)
	}
	if wf == nil {
		return nil, fmt.Errorf("pipeline not found: %s", origRun.PipelineID)
	}
	if !wf.Enabled {
		return nil, fmt.Errorf("%w: %s", domain.ErrPipelineDisabled, origRun.PipelineID)
	}
	if err := e.checkStart(ctx, origRun.ProjectID, origRun.PipelineID, origRun.PipelineVersion); err != nil {
		return nil, err
	}

	steps, err := e.retryDefinition(ctx, origRun)
	if err != nil {
		return nil, err
	}
	if err := ValidateDAG(steps); err != nil {
		return nil, fmt.Errorf("validate pipeline dag: %w", err)
	}
	if err := e.checkPipelinePolicy(ctx, origRun.ProjectID, steps); err != nil {
		return nil, err
	}

	origStepRuns, err := e.store.ListStepRunsByPipelineRunScoped(ctx, scope, originalRunID, maxStepRunsListed, nil)
	if err != nil {
		return nil, fmt.Errorf("list original step runs: %w", err)
	}
	completed := make(map[string]domain.PipelineStepRun, len(origStepRuns))
	for i := range origStepRuns {
		if sr := &origStepRuns[i]; sr.Status == domain.StepCompleted {
			completed[sr.StepRef] = *sr
		}
	}
	rerun, err := again(steps, completed)
	if err != nil {
		return nil, err
	}

	var wfRun *domain.PipelineRun
	var readyCount int
	err = e.inTransition(ctx, func(ctx context.Context, e *PipelineEngine) error {
		original := *origRun
		waitsFor, err := e.undoToWaitFor(ctx, &original)
		if err != nil {
			return err
		}
		refs := rerun
		if original.UndoState != domain.UndoNone {
			refs = slices.Concat(rerun, undoneRefs(steps))
		}
		carried := lo.OmitByKeys(completed, refs)

		now := time.Now()
		wfRun = newRetryRun(ctx, wf, &original)
		wfRun.WaitsForUndoOf = waitsFor
		stepRuns := retryStepRuns(wfRun.ID, steps, carried, now)
		readyCount = lo.CountBy(stepRuns, func(sr domain.PipelineStepRun) bool { return sr.Status == domain.StepPending })

		// A retry is a new run, so it takes a place under the run limit.
		if err := startPipelineRun(ctx, e.store, wfRun, stepRuns, now, wf.MaxConcurrentRuns); err != nil {
			if errors.Is(err, store.ErrBlobNotFound) {
				return retryRefused("the output of a completed step of pipeline run %s was deleted", originalRunID)
			}
			return fmt.Errorf("start retry pipeline run: %w", err)
		}
		e.after(ctx, func(ctx context.Context) { recordPipelineActiveRunDelta(ctx, 1) })

		// The state the completed steps left behind goes with their output.
		for i := range steps {
			sr, ok := carried[steps[i].StepRef]
			if !ok || sr.JobRunID == "" {
				continue
			}
			if err := e.store.CopyRunState(ctx, sr.JobRunID, wfRun.ID); err != nil {
				return fmt.Errorf("copy run state of step %s: %w", sr.StepRef, err)
			}
		}

		if wfRun.Held() {
			return nil
		}
		return e.startFirstSteps(ctx, wfRun, steps, stepRuns)
	})
	if err != nil {
		return nil, err
	}

	telemetry.AddSentryBreadcrumb(ctx, "pipeline.state", "pipeline retry started", map[string]any{
		keyPipelineID:              wfRun.PipelineID, //nolint:nilaway // A transition that returns no error ran its function, which sets wfRun.
		keyPipelineRunID:           wfRun.ID,
		keyProjectID:               wfRun.ProjectID,
		"original_pipeline_run_id": originalRunID,
		"root_count":               readyCount,
	})
	return wfRun, nil
}

// ApplyNewRunOverrides is ApplyStepOverrides for a run that is about to start, or a plan of one. It refuses
// overrides that turn off a step the condition of a remaining step reads: that condition could never be
// evaluated, and its step would hold the run open. A run that exists already is read with
// ApplyStepOverrides, so that it can still be moved and canceled. Each refusal is the caller's to correct and
// wraps ErrStepOverrideRefused.
func ApplyNewRunOverrides(steps []domain.PipelineStep, overrides []domain.StepOverride) ([]domain.PipelineStep, error) {
	kept, err := ApplyStepOverrides(steps, overrides)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", domain.ErrStepOverrideRefused, err)
	}
	if len(kept) == len(steps) {
		return kept, nil
	}
	for i := range kept {
		for _, ref := range conditionStepRefs(kept[i].Condition) {
			if !stepRefExists(kept, ref) && stepRefExists(steps, ref) {
				return nil, fmt.Errorf("%w: the condition of step %q reads step %q, which is turned off",
					domain.ErrStepOverrideRefused, kept[i].StepRef, ref)
			}
		}
	}
	return kept, nil
}

// ApplyStepOverrides filters steps based on trigger-time overrides.
// Steps whose step_ref appears in overrides with enabled=false are removed.
// Remaining steps have their depends_on lists pruned of any removed refs.
// Returns an error if an override references a non-existent step_ref.
func ApplyStepOverrides(steps []domain.PipelineStep, overrides []domain.StepOverride) ([]domain.PipelineStep, error) {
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

func applyStepOverridesFiltered(steps []domain.PipelineStep, overrides []domain.StepOverride) ([]domain.PipelineStep, error) {
	disabledRefs, disabledSet, err := collectDisabledSteps(steps, overrides)
	if err != nil {
		return nil, err
	}

	disabledCount := max(len(disabledRefs), len(disabledSet))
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

	disabled := func(ref string) bool { return stepRefDisabled(disabledRefs, disabledSet, ref) }
	filtered := withoutSteps(steps, disabled, max(len(steps)-disabledCount, 0))
	if len(filtered) == 0 {
		return nil, errors.New("all steps disabled by overrides")
	}

	return filtered, nil
}

// collectDisabledSteps returns the refs the overrides disable and refuses an
// override of an unknown step. Few overrides come back as a slice and many as a
// set; the other result is nil.
func collectDisabledSteps(steps []domain.PipelineStep, overrides []domain.StepOverride) (refs []string, set map[string]struct{}, err error) {
	// Up to this many overrides, scanning the steps is cheaper than indexing them.
	const scanLimit = 8
	if len(overrides) <= scanLimit {
		for _, o := range overrides {
			if !stepRefExists(steps, o.StepRef) {
				return nil, nil, unknownOverrideError(o.StepRef)
			}
			if !o.Enabled {
				refs = append(refs, o.StepRef)
			}
		}
		return refs, nil, nil
	}

	knownRefs := make(map[string]struct{}, len(steps))
	for i := range steps {
		knownRefs[steps[i].StepRef] = struct{}{}
	}
	set = make(map[string]struct{})
	for _, o := range overrides {
		if _, ok := knownRefs[o.StepRef]; !ok {
			return nil, nil, unknownOverrideError(o.StepRef)
		}
		if !o.Enabled {
			set[o.StepRef] = struct{}{}
		}
	}
	return nil, set, nil
}

func unknownOverrideError(ref string) error {
	return fmt.Errorf("step override references unknown step_ref %q", ref)
}

// withoutSteps drops the disabled steps and every dependency on one of them.
func withoutSteps(steps []domain.PipelineStep, disabled func(ref string) bool, size int) []domain.PipelineStep {
	filtered := make([]domain.PipelineStep, 0, size)
	for i := range steps {
		if disabled(steps[i].StepRef) {
			continue
		}
		s := steps[i]
		s.DependsOn = withoutDependencies(s.DependsOn, disabled)
		filtered = append(filtered, s)
	}
	return filtered
}

// withoutDependencies returns deps less the disabled ones. It copies before it
// removes anything, so the caller's slice is never written.
func withoutDependencies(deps []string, disabled func(ref string) bool) []string {
	removeAt := slices.IndexFunc(deps, disabled)
	if removeAt < 0 {
		return deps
	}
	pruned := append(make([]string, 0, len(deps)-1), deps[:removeAt]...)
	for _, dep := range deps[removeAt+1:] {
		if !disabled(dep) {
			pruned = append(pruned, dep)
		}
	}
	return pruned
}

func applySingleDisabledStepOverride(steps []domain.PipelineStep, disabledRef string) ([]domain.PipelineStep, error) {
	if len(steps) == 1 && steps[0].StepRef == disabledRef {
		return nil, errors.New("all steps disabled by overrides")
	}

	disabledIdx := slices.IndexFunc(steps, func(s domain.PipelineStep) bool { return s.StepRef == disabledRef })
	if disabledIdx < 0 {
		return nil, unknownOverrideError(disabledRef)
	}

	filtered := make([]domain.PipelineStep, len(steps)-1)
	copy(filtered, steps[:disabledIdx])
	copy(filtered[disabledIdx:], steps[disabledIdx+1:])

	for i := range filtered {
		filtered[i].DependsOn = withoutDependencies(filtered[i].DependsOn, func(ref string) bool { return ref == disabledRef })
	}

	return filtered, nil
}

func stepRefExists(steps []domain.PipelineStep, ref string) bool {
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
