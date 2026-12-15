package workflow

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"time"

	"github.com/samber/lo"
	"go.opentelemetry.io/otel"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/telemetry"
)

const (
	metadataOriginalWorkflowRunID = "original_workflow_run_id"
	metadataRootCount             = "root_count"
)

// retryStepRuns builds the step runs of a retry: the steps that completed in the
// original run keep their output and the others start over, pending when they
// need no step still to run.
func retryStepRuns(
	workflowRunID string,
	steps []domain.WorkflowStep,
	completed map[string]domain.WorkflowStepRun,
	now time.Time,
) []domain.WorkflowStepRun {
	stepRuns := make([]domain.WorkflowStepRun, len(steps))
	for i := range steps {
		step := &steps[i]
		sr := &stepRuns[i]
		*sr = domain.WorkflowStepRun{
			ID:             domain.NewIDString(),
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
		} else {
			sr.Status = domain.StepWaiting
		}
	}
	return stepRuns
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

// retryBatchStore is the optional batch reader and writer of a bulk replay.
// Queries implements it; a store that does not makes PrepareRetryBatch leave
// the replay on the single-run path.
type retryBatchStore interface {
	GetWorkflowsByIDsScoped(ctx context.Context, scope store.ProjectScope, ids []string) (map[string]*domain.Workflow, error)
	GetWorkflowSnapshotsByIDsScoped(ctx context.Context, scope store.ProjectScope, ids []string) (map[string]*domain.WorkflowSnapshot, error)
	ListStepsByWorkflowVersionsScoped(ctx context.Context, scope store.ProjectScope, refs []store.WorkflowVersionRef) (map[store.WorkflowVersionRef][]domain.WorkflowStep, error)
	ListStepRunsByWorkflowRunsScoped(ctx context.Context, scope store.ProjectScope, workflowRunIDs []string, limit int) (map[string][]domain.WorkflowStepRun, error)
	CountRunningWorkflowRunsByIDsScoped(ctx context.Context, scope store.ProjectScope, workflowIDs []string) (map[string]int, error)
	CreateRetryWorkflowRunBootstrap(ctx context.Context, scope store.ProjectScope, run *domain.WorkflowRun, stepRuns []domain.WorkflowStepRun, startedAt time.Time, maxRunning int) error
	CopyRunStates(ctx context.Context, scope store.ProjectScope, copies []store.RunStateCopy) error
}

// RetryBatch is the shared reads of a bulk replay: the workflows, definitions,
// original step runs, project runnable state and, inside a request transaction
// that holds the run limit locks, the running counts of the workflows.
type RetryBatch struct {
	scope       store.ProjectScope
	workflows   map[string]*domain.Workflow
	definitions map[string]retryDefinitionValue
	stepRuns    map[string][]domain.WorkflowStepRun
	runnable    bool
	limits      *retryLimits
}

type retryDefinitionValue struct {
	steps      []domain.WorkflowStep
	snapshotID string
	err        error
}

type retryLimits struct {
	running map[string]int
}

func sortedVersionRefs(refs map[store.WorkflowVersionRef]struct{}) []store.WorkflowVersionRef {
	return slices.SortedFunc(maps.Keys(refs), func(a, b store.WorkflowVersionRef) int {
		if a.WorkflowID != b.WorkflowID {
			if a.WorkflowID < b.WorkflowID {
				return -1
			}
			return 1
		}
		return a.Version - b.Version
	})
}

// PrepareRetryBatch reads what the retries of runs share in a few statements.
// Any failed read returns nil so the caller keeps the single-run retries and
// their exact per-item errors. The run limit counts are read only when a
// request transaction is held (the bulk replay has already taken every
// workflow's run limit lock) and no definition has a sub-workflow step, whose
// child runs could take another place of the same workflow during the replay.
//
//nolint:cyclop,gocognit,gocyclo,maintidx // One preparation of the reads of a whole bulk replay.
func (e *WorkflowEngine) PrepareRetryBatch(ctx context.Context, scope store.ProjectScope, runs []*domain.WorkflowRun) *RetryBatch {
	batches, ok := e.store.(retryBatchStore)
	if !ok || scope.ProjectID() == "" {
		return nil
	}
	uniqueRuns := make(map[string]*domain.WorkflowRun, len(runs))
	workflowIDs := make(map[string]struct{}, len(runs))
	runIDs := make(map[string]struct{}, len(runs))
	snapshotIDs := make(map[string]struct{}, len(runs))
	refs := make(map[store.WorkflowVersionRef]struct{}, len(runs))
	for _, run := range runs {
		if run == nil {
			continue
		}
		if run.ProjectID != scope.ProjectID() {
			return nil
		}
		uniqueRuns[run.ID] = run
		workflowIDs[run.WorkflowID] = struct{}{}
		runIDs[run.ID] = struct{}{}
		refs[store.WorkflowVersionRef{WorkflowID: run.WorkflowID, Version: run.WorkflowVersion}] = struct{}{}
		if run.WorkflowSnapshotID != "" {
			snapshotIDs[run.WorkflowSnapshotID] = struct{}{}
		}
	}
	if len(uniqueRuns) == 0 {
		return nil
	}
	workflows, err := batches.GetWorkflowsByIDsScoped(ctx, scope, slices.Sorted(maps.Keys(workflowIDs)))
	if err != nil {
		return nil
	}
	runnable, err := e.store.IsProjectRunnable(ctx, scope)
	if err != nil {
		return nil
	}
	snapshots := make(map[string]*domain.WorkflowSnapshot)
	if len(snapshotIDs) > 0 {
		snapshots, err = batches.GetWorkflowSnapshotsByIDsScoped(ctx, scope, slices.Sorted(maps.Keys(snapshotIDs)))
		if err != nil {
			return nil
		}
	}
	stepsByRef, err := batches.ListStepsByWorkflowVersionsScoped(ctx, scope, sortedVersionRefs(refs))
	if err != nil {
		return nil
	}
	stepRuns, err := batches.ListStepRunsByWorkflowRunsScoped(ctx, scope, slices.Sorted(maps.Keys(runIDs)), maxStepRunsListed)
	if err != nil {
		return nil
	}
	parsedSnapshots := make(map[string]retryDefinitionValue, len(snapshotIDs))
	for id := range snapshotIDs {
		snapshot := snapshots[id]
		if snapshot == nil {
			continue
		}
		parsed, parseErr := store.ParseSnapshotDefinition(snapshot.Definition)
		if parseErr != nil {
			parsedSnapshots[id] = retryDefinitionValue{err: fmt.Errorf("parse workflow snapshot: %w", parseErr)}
			continue
		}
		parsedSnapshots[id] = retryDefinitionValue{steps: parsed.Steps, snapshotID: snapshot.ID}
	}
	definitions := make(map[string]retryDefinitionValue, len(uniqueRuns))
	hasSubWorkflow := false
	for id, run := range uniqueRuns {
		var def retryDefinitionValue
		if run.WorkflowSnapshotID != "" {
			if parsed, found := parsedSnapshots[run.WorkflowSnapshotID]; found {
				def = parsed
			}
		}
		if def.err == nil && def.snapshotID == "" {
			def.steps = stepsByRef[store.WorkflowVersionRef{WorkflowID: run.WorkflowID, Version: run.WorkflowVersion}]
		}
		if def.err == nil {
			if err := ValidateDAG(def.steps); err != nil {
				def.err = fmt.Errorf("validate workflow dag: %w", err)
			}
		}
		for i := range def.steps {
			if def.steps[i].SubWorkflowID != "" {
				hasSubWorkflow = true
				break
			}
		}
		definitions[id] = def
	}
	batch := &RetryBatch{
		scope:       scope,
		workflows:   workflows,
		definitions: definitions,
		stepRuns:    stepRuns,
		runnable:    runnable,
	}
	if _, held := store.TxFromContext(ctx); held && !hasSubWorkflow {
		limited := make([]string, 0, len(workflows))
		for id, wf := range workflows {
			if wf != nil && wf.MaxConcurrentRuns > 0 {
				limited = append(limited, id)
			}
		}
		if len(limited) > 0 {
			slices.Sort(limited)
			running, err := batches.CountRunningWorkflowRunsByIDsScoped(ctx, scope, limited)
			if err != nil {
				return nil
			}
			batch.limits = &retryLimits{running: running}
		}
	}
	return batch
}

// RetryWorkflowRunPrepared is RetryWorkflowRun for a run whose shared reads
// PrepareRetryBatch loaded. It follows the same checks, writes and atomic
// transition as RetryWorkflowRun.
//
//nolint:cyclop,gocyclo,maintidx // The same checks and transition as RetryWorkflowRun.
func (e *WorkflowEngine) RetryWorkflowRunPrepared(ctx context.Context, batch *RetryBatch, origRun *domain.WorkflowRun) (*domain.WorkflowRun, error) {
	if batch == nil || origRun == nil {
		return nil, errors.New("retry workflow run prepared: missing batch or run")
	}
	ctx, span := otel.Tracer("strait").Start(ctx, "workflow.RetryWorkflowRunPrepared")
	defer span.End()
	telemetry.AddSentryBreadcrumb(ctx, "workflow.state", "workflow retry requested", map[string]any{
		metadataOriginalWorkflowRunID: origRun.ID,
	})
	if !origRun.Status.IsTerminal() {
		return nil, fmt.Errorf("cannot retry workflow run %s: status is %s (must be terminal)", origRun.ID, origRun.Status)
	}
	if origRun.ProjectID != batch.scope.ProjectID() {
		return e.RetryWorkflowRun(ctx, origRun.ID)
	}
	wf, found := batch.workflows[origRun.WorkflowID]
	if !found {
		return nil, fmt.Errorf("get workflow: %w", store.ErrWorkflowNotFound)
	}
	if wf == nil {
		return nil, fmt.Errorf("workflow not found: %s", origRun.WorkflowID)
	}
	if !wf.Enabled {
		return nil, fmt.Errorf("%w: %s", domain.ErrWorkflowDisabled, origRun.WorkflowID)
	}
	if !batch.runnable {
		return nil, fmt.Errorf("%w: %s", ErrProjectNotRunnable, origRun.ProjectID)
	}
	def, ok := batch.definitions[origRun.ID]
	if !ok {
		return e.RetryWorkflowRun(ctx, origRun.ID)
	}
	if def.err != nil {
		return nil, def.err
	}
	origStepRuns := batch.stepRuns[origRun.ID]
	completed := make(map[string]domain.WorkflowStepRun, len(origStepRuns))
	for i := range origStepRuns {
		sr := &origStepRuns[i]
		if sr.Status == domain.StepCompleted {
			completed[sr.StepRef] = *sr
		}
	}
	wfRun, readyCount, err := e.runRetryTransition(ctx, origRun, wf, def.steps, def.snapshotID, origStepRuns, completed, batch)
	if err != nil {
		return nil, err
	}
	telemetry.AddSentryBreadcrumb(ctx, "workflow.state", "workflow retry started", map[string]any{
		keyWorkflowID:                 wfRun.WorkflowID, //nolint:nilaway // A transition that returns no error ran its function, which sets wfRun.
		keyWorkflowRunID:              wfRun.ID,
		keyProjectID:                  wfRun.ProjectID,
		metadataOriginalWorkflowRunID: origRun.ID,
		metadataRootCount:             readyCount,
	})
	return wfRun, nil
}

// RetryWorkflowRun creates a new workflow run that replays from the first failed step.
// Steps that completed successfully in the original run are copied as-is (pre-completed),
// while the failed step and all downstream steps are re-executed from scratch. The new
// run, its step runs, their state and the first job runs are stored in one transaction.
//
//nolint:cyclop,gocyclo,maintidx // Creates the retry run and carries completed state in one transaction.
func (e *WorkflowEngine) RetryWorkflowRun(
	ctx context.Context,
	originalRunID string,
) (*domain.WorkflowRun, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "workflow.RetryWorkflowRun")
	defer span.End()
	telemetry.AddSentryBreadcrumb(ctx, "workflow.state", "workflow retry requested", map[string]any{
		metadataOriginalWorkflowRunID: originalRunID,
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
	if err := e.requireRunnableProject(ctx, origRun.ProjectID); err != nil {
		return nil, err
	}

	steps, snapshotID, err := e.retryDefinition(ctx, scope, origRun)
	if err != nil {
		return nil, err
	}
	if err := ValidateDAG(steps); err != nil {
		return nil, fmt.Errorf("validate workflow dag: %w", err)
	}

	origStepRuns, err := e.store.ListStepRunsByWorkflowRunScoped(ctx, scope, originalRunID, maxStepRunsListed, nil)
	if err != nil {
		return nil, fmt.Errorf("list original step runs: %w", err)
	}
	completed := make(map[string]domain.WorkflowStepRun, len(origStepRuns))
	for i := range origStepRuns {
		sr := &origStepRuns[i]
		if sr.Status == domain.StepCompleted {
			completed[sr.StepRef] = *sr
		}
	}

	wfRun, readyCount, err := e.runRetryTransition(ctx, origRun, wf, steps, snapshotID, origStepRuns, completed, nil)
	if err != nil {
		return nil, err
	}

	telemetry.AddSentryBreadcrumb(ctx, "workflow.state", "workflow retry started", map[string]any{
		keyWorkflowID:                 wfRun.WorkflowID, //nolint:nilaway // A transition that returns no error ran its function, which sets wfRun.
		keyWorkflowRunID:              wfRun.ID,
		keyProjectID:                  wfRun.ProjectID,
		metadataOriginalWorkflowRunID: originalRunID,
		metadataRootCount:             readyCount,
	})
	return wfRun, nil
}

// runRetryTransition starts the retry run, carries the completed step state
// and starts its first ready steps in one transition. A prepared batch writes
// the step runs and copied state in single statements and takes its run-limit
// place from the batch's cached count when the request transaction holds the
// workflow's lock.
//
//nolint:cyclop,gocognit,gocyclo,maintidx,nestif // The run limit, copied state and first steps stay in one transition.
func (e *WorkflowEngine) runRetryTransition(
	ctx context.Context,
	origRun *domain.WorkflowRun,
	wf *domain.Workflow,
	steps []domain.WorkflowStep,
	snapshotID string,
	origStepRuns []domain.WorkflowStepRun,
	completed map[string]domain.WorkflowStepRun,
	batch *RetryBatch,
) (*domain.WorkflowRun, int, error) {
	var wfRun *domain.WorkflowRun
	var readyCount int
	err := e.inTransition(ctx, func(ctx context.Context, e *WorkflowEngine) error {
		now := time.Now()
		wfRun = newRetryRun(ctx, wf, origRun, snapshotID)
		stepRuns := retryStepRuns(wfRun.ID, steps, completed, now)
		readyCount = lo.CountBy(stepRuns, func(sr domain.WorkflowStepRun) bool { return sr.Status == domain.StepPending })

		// A retry is a new run, so it takes a place under the run limit.
		if batch != nil {
			maxRunning := wf.MaxConcurrentRuns
			if batch.limits != nil {
				if wf.MaxConcurrentRuns > 0 && batch.limits.running[wf.ID] >= wf.MaxConcurrentRuns {
					return fmt.Errorf("start retry workflow run: create workflow bootstrap: %w",
						domain.WorkflowRunLimitReached(wf.ID, wf.MaxConcurrentRuns))
				}
				maxRunning = 0
			}
			if err := startRetryWorkflowRun(ctx, e.store, batch.scope, wfRun, stepRuns, now, maxRunning); err != nil {
				return fmt.Errorf("start retry workflow run: %w", err)
			}
		} else if err := startWorkflowRun(ctx, e.store, wfRun, stepRuns, now, wf.MaxConcurrentRuns); err != nil {
			return fmt.Errorf("start retry workflow run: %w", err)
		}
		wfRun.Status = domain.WfStatusRunning
		wfRun.StartedAt = &now
		e.after(ctx, func(ctx context.Context) { recordWorkflowActiveRunDelta(ctx, 1) })

		// The state the completed steps left behind goes with their output.
		if batch != nil {
			copies := make([]store.RunStateCopy, 0, len(origStepRuns))
			firstStepRef := ""
			for i := range origStepRuns {
				sr := &origStepRuns[i]
				if sr.Status != domain.StepCompleted || sr.JobRunID == "" {
					continue
				}
				if firstStepRef == "" {
					firstStepRef = sr.StepRef
				}
				copies = append(copies, store.RunStateCopy{FromRunID: sr.JobRunID, ToRunID: wfRun.ID})
			}
			if err := copyRetryRunStates(ctx, e.store, batch.scope, copies, firstStepRef); err != nil {
				return err
			}
		} else {
			for i := range origStepRuns {
				sr := &origStepRuns[i]
				if sr.Status != domain.StepCompleted || sr.JobRunID == "" {
					continue
				}
				if err := e.store.CopyRunState(ctx, sr.JobRunID, wfRun.ID); err != nil {
					return fmt.Errorf("copy run state of step %s: %w", sr.StepRef, err)
				}
			}
		}

		return e.startFirstSteps(ctx, wfRun, steps, stepRuns)
	})
	if err != nil {
		return nil, 0, err
	}
	if batch != nil && batch.limits != nil && wf.MaxConcurrentRuns > 0 {
		batch.limits.running[wf.ID]++
	}
	return wfRun, readyCount, nil
}

func startRetryWorkflowRun(ctx context.Context, runStore EngineStore, scope store.ProjectScope, wfRun *domain.WorkflowRun, stepRuns []domain.WorkflowStepRun, now time.Time, maxRunning int) error {
	if prepared, ok := runStore.(interface {
		CreateRetryWorkflowRunBootstrap(ctx context.Context, scope store.ProjectScope, run *domain.WorkflowRun, stepRuns []domain.WorkflowStepRun, startedAt time.Time, maxRunning int) error
	}); ok {
		if err := prepared.CreateRetryWorkflowRunBootstrap(ctx, scope, wfRun, stepRuns, now, maxRunning); err != nil {
			return fmt.Errorf("create workflow bootstrap: %w", err)
		}
		return nil
	}
	return startWorkflowRun(ctx, runStore, wfRun, stepRuns, now, maxRunning)
}

func copyRetryRunStates(ctx context.Context, runStore EngineStore, scope store.ProjectScope, copies []store.RunStateCopy, firstStepRef string) error {
	if len(copies) == 0 {
		return nil
	}
	if batched, ok := runStore.(interface {
		CopyRunStates(ctx context.Context, scope store.ProjectScope, copies []store.RunStateCopy) error
	}); ok {
		if err := batched.CopyRunStates(ctx, scope, copies); err != nil {
			return fmt.Errorf("copy run state of step %s: %w", firstStepRef, err)
		}
		return nil
	}
	for _, stateCopy := range copies {
		if err := runStore.CopyRunState(ctx, stateCopy.FromRunID, stateCopy.ToRunID); err != nil {
			return fmt.Errorf("copy run state: %w", err)
		}
	}
	return nil
}

// ApplyStepOverrides filters steps based on trigger-time overrides.
// Steps whose step_ref appears in overrides with enabled=false are removed.
// Remaining steps have their depends_on lists pruned of any removed refs.
// Returns an error if an override references a non-existent step_ref.
func ApplyStepOverrides(steps []domain.WorkflowStep, overrides []domain.StepOverride) ([]domain.WorkflowStep, error) {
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
func collectDisabledSteps(steps []domain.WorkflowStep, overrides []domain.StepOverride) (refs []string, set map[string]struct{}, err error) {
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
func withoutSteps(steps []domain.WorkflowStep, disabled func(ref string) bool, size int) []domain.WorkflowStep {
	filtered := make([]domain.WorkflowStep, 0, size)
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

func applySingleDisabledStepOverride(steps []domain.WorkflowStep, disabledRef string) ([]domain.WorkflowStep, error) {
	if len(steps) == 1 && steps[0].StepRef == disabledRef {
		return nil, errors.New("all steps disabled by overrides")
	}

	disabledIdx := slices.IndexFunc(steps, func(s domain.WorkflowStep) bool { return s.StepRef == disabledRef })
	if disabledIdx < 0 {
		return nil, unknownOverrideError(disabledRef)
	}

	filtered := make([]domain.WorkflowStep, len(steps)-1)
	copy(filtered, steps[:disabledIdx])
	copy(filtered[disabledIdx:], steps[disabledIdx+1:])

	for i := range filtered {
		deps := filtered[i].DependsOn
		if at := slices.Index(deps, disabledRef); at >= 0 {
			pruned := make([]string, 0, len(deps)-1)
			pruned = append(pruned, deps[:at]...)
			pruned = append(pruned, deps[at+1:]...)
			filtered[i].DependsOn = pruned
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
