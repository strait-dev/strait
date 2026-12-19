package pipelines

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/samber/lo"
	"go.opentelemetry.io/otel"

	"strait/internal/domain"
	storepkg "strait/internal/store"
	"strait/internal/telemetry"
)

type StepCallback struct {
	// transition and unbound are set on the copy that writes inside a transition.
	transition

	store         CallbackStore
	engine        *PipelineEngine
	logger        *slog.Logger
	metrics       *telemetry.Metrics
	stepsCache    *DefinitionCache
	waitFilter    WaitFilter
	definitions   *definitionCache
	unbound       *StepCallback
	jobDependents *jobDependents
	handoffs      *handoffGroups
	// together is set on the copy that records many step ends in one transaction.
	together bool
}

// WaitFilter reports whether a payload satisfies the filter expression of an
// event wait.
type WaitFilter func(filterExpr, payload json.RawMessage) (bool, error)

// CallbackStore is what advancing a pipeline run needs. Every method is
// required: a store that lacked one would split a transition or lose a repair.
type CallbackStore interface {
	transactor
	LockPipelineStepsByJobRunIDs(ctx context.Context, jobRunIDs []string) ([]domain.PipelineRun, []domain.PipelineStepRun, error)
	// SendKeyEvent stores the event of a step for the waits on its key.
	SendKeyEvent(ctx context.Context, scope storepkg.ProjectScope, event *domain.KeyEvent) error
	// RetryStepAdvances records that the transition of some steps has to run again.
	RetryStepAdvances(ctx context.Context, stepRunIDs []string, failures int, cause string, delay time.Duration) error
	// CompleteFinishedPipelineRuns completes the finished pipeline runs of a
	// project in one statement.
	CompleteFinishedPipelineRuns(ctx context.Context, scope storepkg.ProjectScope, runs []storepkg.PipelineRunHeld, finishedAt time.Time) ([]string, error)
	GetPipelineStepCompletionSummaryScoped(ctx context.Context, scope storepkg.ProjectScope, pipelineRunID string) (storepkg.PipelineStepCompletionSummary, error)
	undoStore
	CreatePipelineStepDecisions(ctx context.Context, decisions []*domain.PipelineStepDecision) error
	GetStepRunByJobRunID(ctx context.Context, jobRunID string) (*domain.PipelineStepRun, error)
	GetPipelineStepRun(ctx context.Context, id string) (*domain.PipelineStepRun, error)
	GetPipelineStepRunScoped(ctx context.Context, scope storepkg.ProjectScope, id string) (*domain.PipelineStepRun, error)
	UpdateStepRunStatusScoped(ctx context.Context, scope storepkg.ProjectScope, id string, status domain.StepRunStatus, fields map[string]any) error
	UpdateStepRunStatusFrom(ctx context.Context, id string, from, to domain.StepRunStatus, fields map[string]any) error
	LockPipelineRuns(ctx context.Context, ids []string) ([]domain.PipelineRun, error)
	LockPipelineStep(ctx context.Context, stepRunID string) (*domain.PipelineRun, *domain.PipelineStepRun, error)
	LockPipelineStepByJobRunID(ctx context.Context, jobRunID string) (*domain.PipelineRun, *domain.PipelineStepRun, error)
	ResolveStepRuns(ctx context.Context, steps []storepkg.StepResolution) (map[string]*storepkg.StepAdvance, error)
	ListUncountedStepRunsScoped(ctx context.Context, scope storepkg.ProjectScope, pipelineRunID string) ([]domain.PipelineStepRun, error)
	// ListPipelineStepRunsByIDs and GetPipelineRun are the reads that learn a row's project from its id.
	ListPipelineStepRunsByIDs(ctx context.Context, ids []string) ([]domain.PipelineStepRun, error)
	GetPipelineRun(ctx context.Context, id string) (*domain.PipelineRun, error)
	GetPipelineRunScoped(ctx context.Context, scope storepkg.ProjectScope, id string) (*domain.PipelineRun, error)
	UpdatePipelineRunStatusScoped(ctx context.Context, scope storepkg.ProjectScope, id string, from, to domain.PipelineRunStatus, fields map[string]any) error
	ListStepRunsByPipelineRunScoped(ctx context.Context, scope storepkg.TenantScope, pipelineRunID string, limit int, cursor *domain.PageCursor) ([]domain.PipelineStepRun, error)
	ListRunnableStepRunsByPipelineRunScoped(ctx context.Context, scope storepkg.ProjectScope, pipelineRunID string, limit int) ([]domain.PipelineStepRun, error)
	ListRunningStepRunsByPipelineRunScoped(ctx context.Context, scope storepkg.ProjectScope, pipelineRunID string, limit int) ([]domain.PipelineStepRun, error)
	ListStepRunStatusesByPipelineRunScoped(ctx context.Context, scope storepkg.ProjectScope, pipelineRunID string) (map[string]domain.StepRunStatus, error)
	CancelNonTerminalStepRunsScoped(ctx context.Context, scope storepkg.ProjectScope, pipelineRunID string, finishedAt time.Time, reason string) (storepkg.CanceledSteps, error)
	LockPipelineRunTreesScoped(ctx context.Context, scope storepkg.ProjectScope, ids []string) ([]domain.PipelineRun, error)
	LockPipelineRunsOfJobRunsScoped(ctx context.Context, scope storepkg.TenantScope, jobRunIDs []string) error
	LockPipelineRunsOfBulkCancelScoped(ctx context.Context, scope storepkg.TenantScope, f storepkg.BulkCancelFilter) error
	LockRunTreesScoped(ctx context.Context, scope storepkg.TenantScope, ids []string) error
	CancelDescendantsOfRunsScoped(ctx context.Context, scope storepkg.TenantScope, parentIDs []string, finishedAt time.Time, reason string) (storepkg.CanceledDescendants, error)
	UpdateRunStatusScoped(ctx context.Context, scope storepkg.TenantScope, id string, from, to domain.RunStateName, fields map[string]any) error
	BulkCancelRunsScoped(ctx context.Context, scope storepkg.TenantScope, ids []string, finishedAt time.Time, reason string) ([]storepkg.BulkCancelResult, error)
	BulkCancelByFilterScoped(ctx context.Context, scope storepkg.TenantScope, f storepkg.BulkCancelFilter, now time.Time, reason string) ([]string, error)
	GetRunsByIDsScoped(ctx context.Context, scope storepkg.TenantScope, ids []string) (map[string]*domain.JobRun, error)
	ListStepJobRunIDsScoped(ctx context.Context, scope storepkg.ProjectScope, pipelineRunIDs []string) ([]string, error)
	ListCanceledStepJobIDsScoped(ctx context.Context, scope storepkg.ProjectScope, pipelineRunID string) ([]string, error)
	CancelJobRunsByPipelineRunScoped(ctx context.Context, scope storepkg.ProjectScope, pipelineRunID string, finishedAt time.Time, reason string) (int64, error)
	SkipStepRunsByRefs(ctx context.Context, pipelineRunID string, refs []string, finishedAt time.Time) (storepkg.SkippedSteps, error)
	CancelStepWaitsScoped(ctx context.Context, scope storepkg.ProjectScope, pipelineRunID, stepRunID, reason string) error
	GetStepOutputsScoped(ctx context.Context, scope storepkg.ProjectScope, pipelineRunID string, stepRefs []string) (map[string]storepkg.StepOutput, error)
	ListStepsByPipelineVersionScoped(ctx context.Context, scope storepkg.ProjectScope, pipelineID string, version int) ([]domain.PipelineStep, error)
	GetPipelineScoped(ctx context.Context, scope storepkg.ProjectScope, id string) (*domain.Pipeline, error)
	GetStepRunByPipelineRunAndRefScoped(ctx context.Context, scope storepkg.ProjectScope, pipelineRunID, stepRef string) (*domain.PipelineStepRun, error)
	AppendAuditEvents(ctx context.Context, events ...*domain.AuditEvent) error
	UpdateRunStatus(ctx context.Context, id string, from, to domain.RunStateName, fields map[string]any) error
	// The dependency listener learns a job from a notification that names no project.
	ListDependentsByDependencyJob(ctx context.Context, dependsOnJobID string) ([]domain.JobDependency, error)
	ListWaitingRunsByJobIDs(ctx context.Context, jobIDs []string, limit int) ([]domain.JobRun, error)
	ListRunsWithSatisfiedDependencies(ctx context.Context, runs []domain.JobRun) ([]string, error)
	GetPipelineRunsByParentScoped(ctx context.Context, scope storepkg.ProjectScope, parentPipelineRunID string) ([]domain.PipelineRun, error)
	GetEventTriggerByStepRunIDScoped(ctx context.Context, scope storepkg.ProjectScope, stepRunID string) (*domain.EventTrigger, error)
	ListPipelineEnvironmentIDs(ctx context.Context, scope storepkg.ProjectScope, pipelineID string, version int) ([]string, error)
}

// undoStore is what the undo of a pipeline run reads and writes.
type undoStore interface {
	BeginPipelineUndo(ctx context.Context, scope storepkg.ProjectScope, pipelineRunID string) (bool, error)
	BeginPipelineUndoOnFailure(ctx context.Context, scope storepkg.ProjectScope, pipelineRunID string) (bool, error)
	WakePipelineUndo(ctx context.Context, scope storepkg.ProjectScope, pipelineRunID string, delay time.Duration) error
	EndPipelineUndo(ctx context.Context, scope storepkg.ProjectScope, pipelineRunID string, state domain.UndoState) error
	CancelIdleJobRunsByPipelineRun(ctx context.Context, scope storepkg.ProjectScope, pipelineRunID string, finishedAt time.Time, reason string) (int64, error)
	ListUndoStepWork(ctx context.Context, scope storepkg.ProjectScope, pipelineRunID string) ([]storepkg.UndoStepWork, error)
	CreateUndoSteps(ctx context.Context, scope storepkg.ProjectScope, steps []domain.CompensationRun, from map[string]storepkg.ValueOwner) error
	SettleUndoSteps(ctx context.Context, scope storepkg.ProjectScope, pipelineRunID string) error
	StartUndoSteps(ctx context.Context, scope storepkg.ProjectScope, ids, jobRunIDs []string) error
	FailUndoStep(ctx context.Context, scope storepkg.ProjectScope, id, reason string) error
	ListUndoSteps(ctx context.Context, scope storepkg.ProjectScope, pipelineRunID string) ([]domain.CompensationRun, error)
	HasPipelineRetry(ctx context.Context, scope storepkg.ProjectScope, pipelineRunID string) (bool, error)
	StartRunsHeldByUndo(ctx context.Context, scope storepkg.ProjectScope, pipelineRunID string) ([]string, error)
}

// NewStepCallback creates a new step callback handler for pipeline progression.
func NewStepCallback(store CallbackStore, engine *PipelineEngine, logger *slog.Logger) *StepCallback {
	if logger == nil {
		logger = slog.Default()
	}

	callback := &StepCallback{
		store:       store,
		engine:      engine,
		logger:      logger,
		definitions: newDefinitionLookups(),
	}
	if engine != nil {
		engine.callback = callback
	}
	return callback
}

// wfCtx is a pipeline run with the steps it was started from. Everything but run
// is shared between callbacks and read only.
type wfCtx struct {
	run        *domain.PipelineRun
	steps      []domain.PipelineStep
	stepByRef  map[string]domain.PipelineStep
	stepIndex  map[string]int
	dependents map[string][]string
}

// WithDefinitionCache makes the callback read pipeline versions through cache.
func (s *StepCallback) WithDefinitionCache(cache *DefinitionCache) *StepCallback {
	s.stepsCache = cache
	return s
}

func (s *StepCallback) WithMetrics(m *telemetry.Metrics) *StepCallback {
	s.metrics = m
	return s
}

// WithWaitFilter sets how the filter of an event wait is evaluated when a step
// emits an event. Without one, a step resolves no wait that has a filter.
func (s *StepCallback) WithWaitFilter(filter WaitFilter) *StepCallback {
	s.waitFilter = filter
	return s
}

func (s *StepCallback) OnJobRunTerminal(ctx context.Context, run *domain.JobRun) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "pipeline.OnJobRunTerminal")
	defer span.End()

	if run == nil {
		return nil
	}
	// Releasing waiting runs may fail without failing the step's transition.
	root := s.outside()
	defer s.after(ctx, func(ctx context.Context) { root.tryReleaseDependencyRuns(ctx, run) })

	if s.wakeUndoOfJob(ctx, run) {
		return nil
	}

	if run.PipelineStepRunID == "" {
		return nil
	}

	if err := s.finishRun(ctx, run); err != nil {
		s.logger.Error("failed to advance pipeline for job run", "job_run_id", run.ID, "error", err)
		s.scheduleStepRetry(ctx, []string{run.PipelineStepRunID}, err)
		return fmt.Errorf("advance pipeline for job run %s: %w", run.ID, err)
	}
	return nil
}

// OnJobRunsTerminal hands the engine the runs a reaper pass ended, with the claims the pass
// judged in ctx. The steps of one project's runs are recorded together, at most
// handoffGroupLimit in a transaction. Any other run, and each run of a group that could not be
// recorded, goes through OnJobRunTerminal on its own. A failure of one run is joined into the
// result and does not stop the rest: the repair sweep finds a step that stayed behind.
func (s *StepCallback) OnJobRunsTerminal(ctx context.Context, runs []*domain.JobRun) error {
	inSteps, alone := lo.FilterReject(runs, func(run *domain.JobRun, _ int) bool { return endsInGroup(run) })
	// A caller's transaction cannot outlive a group that fails in it.
	if s.effects != nil || heldTransaction(ctx) {
		inSteps, alone = nil, runs
	} else {
		alone = s.releaseOutsideSteps(ctx, alone)
	}
	for _, project := range lo.PartitionBy(inSteps, func(run *domain.JobRun) string { return run.ProjectID }) {
		for _, group := range lo.Chunk(project, handoffGroupLimit) {
			if len(group) == 1 || !s.endRunsTogether(ctx, group) {
				alone = append(alone, group...)
			}
		}
	}
	var errs []error
	for _, run := range alone {
		if err := s.OnJobRunTerminal(ctx, run); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// endsInGroup reports whether the step end of run may be recorded with others. A large result may need object
// storage, which a group does not wait for.
func endsInGroup(run *domain.JobRun) bool {
	return run != nil && run.ResultRef == nil && run.PipelineStepRunID != "" && run.Status.IsFinal() && !isCompensationJobRun(run)
}

// OnEventReceived handles progression when an external event is received for a pipeline step.
func (s *StepCallback) OnEventReceived(ctx context.Context, trigger *domain.EventTrigger) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "pipeline.OnEventReceived")
	defer span.End()

	if trigger == nil {
		return nil
	}
	isPipelineStepEvent := trigger.SourceType == domain.EventSourcePipelineStep
	hasStepRunID := trigger.PipelineStepRunID != ""
	if !isPipelineStepEvent || !hasStepRunID {
		return nil
	}

	return s.inTransition(ctx, func(ctx context.Context, s *StepCallback) error {
		return s.finishEventStep(ctx, trigger)
	})
}

// OnStepCompleted handles pipeline progression after a step is externally completed
// (e.g., by a sleep's timer). The step must already be in a terminal state.
func (s *StepCallback) OnStepCompleted(ctx context.Context, pipelineRunID, stepRunID string) {
	ctx, span := otel.Tracer("strait").Start(ctx, "pipeline.OnStepCompleted")
	defer span.End()

	if err := s.advanceEndedSteps(ctx, []string{stepRunID}); err != nil {
		s.logger.Error("OnStepCompleted: failed to advance pipeline",
			"pipeline_run_id", pipelineRunID, "step_run_id", stepRunID, "error", err)
	}
}

// OnStepFailed handles pipeline progression after a step fails, respecting the
// step's on_failure policy.
func (s *StepCallback) OnStepFailed(ctx context.Context, pipelineRunID, stepRunID string) {
	ctx, span := otel.Tracer("strait").Start(ctx, "pipeline.OnStepFailed")
	defer span.End()

	if err := s.advanceEndedSteps(ctx, []string{stepRunID}); err != nil {
		s.logger.Error("OnStepFailed: failed to handle step failure",
			"pipeline_run_id", pipelineRunID, "step_run_id", stepRunID, "error", err)
	}
}

// releaseOutsideSteps is OnJobRunTerminal for the final runs of runs that ran no step and undo
// nothing: all it does for such a run is release the runs that wait on its job, and one release
// covers every run of a job. It returns the other runs.
func (s *StepCallback) releaseOutsideSteps(ctx context.Context, runs []*domain.JobRun) []*domain.JobRun {
	outside, rest := lo.FilterReject(runs, func(run *domain.JobRun, _ int) bool {
		return run != nil && run.PipelineStepRunID == "" && run.Status.IsFinal() && !isCompensationJobRun(run)
	})
	for _, run := range lo.UniqBy(outside, func(run *domain.JobRun) string { return run.JobID }) {
		s.tryReleaseDependencyRuns(ctx, run)
	}
	return rest
}

func (s *StepCallback) loadWfCtx(ctx context.Context, pipelineRunID string) (*wfCtx, error) {
	wfRun, err := s.store.GetPipelineRun(ctx, pipelineRunID)
	if err != nil {
		return nil, fmt.Errorf("get pipeline run: %w", err)
	}
	if wfRun == nil {
		return nil, fmt.Errorf("pipeline run not found: %s", pipelineRunID)
	}
	return s.wfCtxFor(ctx, wfRun)
}

func (s *StepCallback) wfCtxFor(ctx context.Context, wfRun *domain.PipelineRun) (*wfCtx, error) {
	d, err := s.loadDefinition(ctx, wfRun)
	if err != nil {
		return nil, err
	}
	return &wfCtx{run: wfRun, steps: d.steps, stepByRef: d.stepByRef, stepIndex: d.stepIndex, dependents: d.dependents}, nil
}

// listStepsByPipelineVersion reads the steps of a version of a pipeline of the project. The cache is
// keyed by the pipeline, which belongs to one project, so a project that is not the pipeline's loads
// nothing into it.
func (s *StepCallback) listStepsByPipelineVersion(ctx context.Context, projectID, pipelineID string, version int) ([]domain.PipelineStep, error) {
	key := pipelineStepsVersionKey{PipelineID: pipelineID, Version: version}
	loader := func(loadCtx context.Context, loadKey pipelineStepsVersionKey) ([]domain.PipelineStep, error) {
		scope, err := projectScopeOf(projectID)
		if err != nil {
			return nil, err
		}
		steps, err := s.store.ListStepsByPipelineVersionScoped(loadCtx, scope, loadKey.PipelineID, loadKey.Version)
		if err != nil {
			return nil, err
		}
		return domain.ClonePipelineSteps(steps), nil
	}
	if s.stepsCache == nil {
		return loader(ctx, key)
	}
	return s.stepsCache.load(ctx, key, loader)
}

// finishJobStep records the end of the step that run executed and advances its
// pipeline run.
func (s *StepCallback) finishJobStep(ctx context.Context, run *domain.JobRun) error {
	wfRun, stepRun, err := s.store.LockPipelineStepByJobRunID(ctx, run.ID)
	if err != nil {
		return fmt.Errorf("lock pipeline step of job run: %w", err)
	}
	if wfRun == nil || stepRun == nil {
		return nil
	}
	if stepRun.Status.IsTerminal() {
		s.wakeUndoOfStep(ctx, wfRun)
		return nil
	}
	wc, err := s.wfCtxFor(ctx, wfRun)
	if err != nil {
		return fmt.Errorf("load pipeline context: %w", err)
	}
	end, err := s.jobStepEnd(wc, run, stepRun)
	if err != nil {
		return err
	}
	return s.finishSteps(ctx, []finishedStep{end})
}

// jobStepEnd is the end of the step stepRun, executed by the job run run. It
// applies the output transform of the step and moves stepRun to its final state
// in memory.
func (s *StepCallback) jobStepEnd(wc *wfCtx, run *domain.JobRun, stepRun *domain.PipelineStepRun) (finishedStep, error) {
	stepStatus, fields := mapRunStatusToStepStatus(run)

	from := stepRun.Status
	finishedAt := time.Now()
	stepRun.Status = stepStatus
	stepRun.FinishedAt = &finishedAt
	if stepErr, ok := fields[fieldError].(string); ok {
		stepRun.Error = stepErr
	}
	end := finishedStep{wc: wc, from: from, outputFrom: storepkg.RunValueOwner(wc.run.ProjectID, run.ID)}
	if stepStatus == domain.StepCompleted {
		var err error
		if stepRun.Output, stepRun.OutputRef, err = s.stepOutput(wc, run, stepRun.StepRef, end.outputFrom); err != nil {
			return finishedStep{}, err
		}
	}
	end.step = *stepRun
	return end, nil
}

// stepOutput is the output of the step stepRef from the result of its completed job run, inline or
// as a reference of owner, which is the run. Only a transform needs the bytes of a large result.
func (s *StepCallback) stepOutput(
	wc *wfCtx, run *domain.JobRun, stepRef string, owner storepkg.ValueOwner,
) (json.RawMessage, *domain.ValueRef, error) {
	transform := wc.stepByRef[stepRef].OutputTransform
	if transform == "" || len(run.Result) == 0 && run.ResultRef == nil {
		if run.ResultRef != nil {
			return nil, run.ResultRef, nil
		}
		return run.Result, nil, nil
	}
	result := run.Result
	if run.ResultRef != nil {
		loaded, ok, err := s.values.load(owner, *run.ResultRef)
		if err != nil {
			return nil, nil, fmt.Errorf("read result of step %s: %w", stepRef, err)
		}
		if !ok {
			return nil, nil, errValuesWanted
		}
		result = loaded
	}
	transformed, err := ApplyOutputTransform(result, transform)
	if err != nil {
		s.logger.Warn("output transform failed, keeping original output",
			"step_ref", stepRef, "transform", transform, "error", err)
		if run.ResultRef != nil {
			return nil, run.ResultRef, nil
		}
		return run.Result, nil, nil
	}
	ref, ok := s.values.saveFor(owner, transformed)
	if !ok {
		return nil, nil, errValuesWanted
	}
	if ref != nil {
		return nil, ref, nil
	}
	return transformed, nil, nil
}

func (s *StepCallback) finishEventStep(ctx context.Context, trigger *domain.EventTrigger) error {
	wfRun, stepRun, err := s.store.LockPipelineStep(ctx, trigger.PipelineStepRunID)
	if err != nil {
		return fmt.Errorf("get step run for event trigger: %w", err)
	}
	if wfRun == nil || stepRun == nil {
		return nil
	}

	// The API completes the step with the trigger, so it may be completed
	// already. A step that ended any other way does not go on.
	from := stepRun.Status
	if from.IsTerminal() && from != domain.StepCompleted {
		return nil
	}
	wc, err := s.wfCtxFor(ctx, wfRun)
	if err != nil {
		return fmt.Errorf("load pipeline context: %w", err)
	}
	if !from.IsTerminal() {
		now := time.Now()
		stepRun.Status = domain.StepCompleted
		stepRun.FinishedAt = &now
		if len(trigger.ResponsePayload) > 0 {
			stepRun.Output = trigger.ResponsePayload
		}
		startedAt := stepRun.StartedAt
		s.after(ctx, func(ctx context.Context) { recordPipelineDurableWait(ctx, startedAt, now) })
	}
	return s.finishSteps(ctx, []finishedStep{{
		wc: wc, step: *stepRun, from: from, counted: s.endedStep(wc, *stepRun, from.IsTerminal()),
	}})
}

// endedStep is what follows a step ending by a wait: its duration is recorded
// when something else wrote its end.
func (s *StepCallback) endedStep(wc *wfCtx, step domain.PipelineStepRun, writtenBefore bool) func(context.Context) {
	if !writtenBefore {
		return nil
	}
	return func(ctx context.Context) {
		recordPipelineStepDuration(ctx, pipelineStepKind(wc, &step), pipelineStepOutcome(step.Status), step.StartedAt, time.Now())
	}
}

// advanceEndedSteps advances the pipeline runs of steps whose end is already
// written, all in one transition.
func (s *StepCallback) advanceEndedSteps(ctx context.Context, stepRunIDs []string) error {
	if len(stepRunIDs) == 0 {
		return nil
	}
	err := s.inTransition(ctx, func(ctx context.Context, s *StepCallback) error {
		return s.advanceWrittenSteps(ctx, stepRunIDs, false)
	})
	if err != nil {
		s.scheduleStepRetry(ctx, stepRunIDs, err)
	}
	return err
}

// advanceWrittenSteps advances the pipeline runs of steps whose end is written, inside the
// transition the caller holds. Reading and counting take a fixed number of statements however many
// steps there are. writtenBefore says that the end was written by something that did not record
// the step's duration.
func (s *StepCallback) advanceWrittenSteps(ctx context.Context, stepRunIDs []string, writtenBefore bool) error {
	steps, contexts, err := s.lockWrittenSteps(ctx, stepRunIDs)
	if err != nil {
		return err
	}
	finished := make([]finishedStep, 0, len(steps))
	for i := range steps {
		wc := contexts[steps[i].PipelineRunID]
		if wc == nil || !steps[i].Status.IsTerminal() {
			continue
		}
		finished = append(finished, finishedStep{
			wc: wc, step: steps[i], from: steps[i].Status, counted: s.endedStep(wc, steps[i], writtenBefore),
		})
	}
	return s.finishSteps(ctx, finished)
}

// lockWrittenSteps reads the steps, locks their pipeline runs and returns the context of each run by
// its id. A run that is gone has none.
func (s *StepCallback) lockWrittenSteps(ctx context.Context, stepRunIDs []string) ([]domain.PipelineStepRun, map[string]*wfCtx, error) {
	steps, err := s.store.ListPipelineStepRunsByIDs(ctx, stepRunIDs)
	if err != nil {
		return nil, nil, fmt.Errorf("get ended step runs: %w", err)
	}
	runIDs := lo.Uniq(lo.Map(steps, func(sr domain.PipelineStepRun, _ int) string { return sr.PipelineRunID }))
	if len(runIDs) == 0 {
		return nil, nil, nil
	}
	runs, err := s.store.LockPipelineRuns(ctx, runIDs)
	if err != nil {
		return nil, nil, fmt.Errorf("lock pipeline runs: %w", err)
	}
	contexts := make(map[string]*wfCtx, len(runs))
	for i := range runs {
		wc, err := s.wfCtxFor(ctx, &runs[i])
		if err != nil {
			return nil, nil, fmt.Errorf("load pipeline context: %w", err)
		}
		contexts[runs[i].ID] = wc
	}
	return steps, contexts, nil
}

func mapRunStatusToStepStatus(run *domain.JobRun) (status domain.StepRunStatus, updates map[string]any) {
	fields := make(map[string]any)

	switch run.Status {
	case domain.RunStateCompleted:
		if len(run.Result) > 0 {
			fields["output"] = run.Result
		}
		return domain.StepCompleted, fields
	case domain.RunStateCanceled:
		return domain.StepCanceled, fields
	case domain.RunStateFailed, domain.RunStateDeadLetter, domain.RunStateTimedOut, domain.RunStateExpired:
		if run.Error != "" {
			fields[fieldError] = run.Error
		} else {
			fields[fieldError] = fmt.Sprintf("job run ended with status %s", run.Status)
		}
		return domain.StepFailed, fields
	default:
		if run.Error != "" {
			fields[fieldError] = run.Error
		} else {
			fields[fieldError] = fmt.Sprintf("job run ended with unexpected status %s", run.Status)
		}
		return domain.StepFailed, fields
	}
}

func (s *StepCallback) recordDecision(ctx context.Context, stepRun *domain.PipelineStepRun, decisionType, decision, explanation string, details json.RawMessage) {
	if stepRun == nil || stepRun.PipelineRunID == "" {
		return
	}
	record := &domain.PipelineStepDecision{
		PipelineRunID: stepRun.PipelineRunID,
		StepRunID:     stepRun.ID,
		StepRef:       stepRun.StepRef,
		DecisionType:  decisionType,
		Decision:      decision,
		Explanation:   explanation,
		Details:       details,
	}
	pending := s.effects
	if pending == nil {
		writeDecisions(ctx, s.store, []*domain.PipelineStepDecision{record})
		return
	}
	pending.decisions = append(pending.decisions, record)
	if len(pending.decisions) > 1 {
		return
	}
	root := s.outside()
	s.after(ctx, func(ctx context.Context) {
		writeDecisions(ctx, root.store, pending.decisions)
	})
}

// writeDecisions records why steps moved or waited. A decision explains and
// never drives a step, so a failed write is only logged.
func writeDecisions(ctx context.Context, store CallbackStore, decisions []*domain.PipelineStepDecision) {
	if len(decisions) == 0 {
		return
	}
	if err := store.CreatePipelineStepDecisions(ctx, decisions); err != nil {
		slog.WarnContext(ctx, "failed to record step decisions",
			"pipeline_run_id", decisions[0].PipelineRunID, "step_run_id", decisions[0].StepRunID,
			"decisions", len(decisions), "error", err)
	}
}

func (s *StepCallback) tryReleaseDependencyRuns(ctx context.Context, run *domain.JobRun) {
	if run == nil || !run.Status.IsFinal() {
		return
	}
	s.releaseDependents(ctx, run.JobID)
}

// releaseDependents queues the runs that wait only for jobID.
func (s *StepCallback) releaseDependents(ctx context.Context, jobID string) {
	none, generation := s.jobDependents.lookup(jobID)
	if none {
		return
	}
	deps, err := s.store.ListDependentsByDependencyJob(ctx, jobID)
	if err != nil {
		s.logger.Error("dependency release: list dependents failed", "job_id", jobID, "error", err)
		return
	}
	if len(deps) == 0 {
		s.jobDependents.remember(jobID, generation)
		return
	}

	dependentJobIDs := make([]string, 0, len(deps))
	seen := make(map[string]struct{}, len(deps))
	for _, dep := range deps {
		if _, ok := seen[dep.JobID]; ok {
			continue
		}
		seen[dep.JobID] = struct{}{}
		dependentJobIDs = append(dependentJobIDs, dep.JobID)
	}

	waitingRuns, err := s.store.ListWaitingRunsByJobIDs(ctx, dependentJobIDs, 1000)
	if err != nil {
		s.logger.Error("dependency release: list waiting runs failed", "job_ids", dependentJobIDs, "error", err)
		return
	}

	satisfied, err := s.store.ListRunsWithSatisfiedDependencies(ctx, waitingRuns)
	if err != nil {
		// The runs it could decide are still released.
		s.logger.Error("dependency release: dependency check failed", "job_id", jobID, "error", err)
	}

	for _, runID := range satisfied {
		releaseCtx := storepkg.WithRunNeverStarted(ctx, runID)
		err := s.store.UpdateRunStatus(releaseCtx, runID, domain.RunStateWaiting, domain.RunStateQueued, nil)
		// A conflict means the run moved since the list, so there is nothing to release.
		if err != nil && !errors.Is(err, storepkg.ErrRunConflict) {
			s.logger.Error("dependency release: failed to queue waiting run", "run_id", runID, "error", err)
		}
	}
}
