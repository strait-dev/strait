package pipelines

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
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
	snapshots     *snapshotCache
	unbound       *StepCallback
	jobDependents *jobDependents
	handoffs      *handoffGroups
}

// WaitFilter reports whether a payload satisfies the filter expression of an
// event wait.
type WaitFilter func(filterExpr, payload json.RawMessage) (bool, error)

// CallbackStore is what advancing a pipeline run needs. Every method is
// required: a store that lacked one would split a transition or lose a repair.
type CallbackStore interface {
	transactor
	LockPipelineStepsByJobRunIDs(ctx context.Context, jobRunIDs []string) ([]domain.PipelineRun, []domain.PipelineStepRun, error)
	// ReceiveEventsAndCompleteSteps receives the event waits of many pipeline
	// steps in a fixed number of statements.
	ReceiveEventsAndCompleteSteps(ctx context.Context, scope storepkg.TenantScope, waits []storepkg.EventStepWait, payload json.RawMessage, receivedAt time.Time, sentBy string) ([]storepkg.EventStepWait, error)
	// RetryStepAdvances records that the transition of some steps has to run again.
	RetryStepAdvances(ctx context.Context, stepRunIDs []string, failures int, cause string, delay time.Duration) error
	// CompleteFinishedPipelineRuns completes the finished pipeline runs of a
	// project in one statement.
	CompleteFinishedPipelineRuns(ctx context.Context, scope storepkg.ProjectScope, runs []storepkg.PipelineRunHeld, finishedAt time.Time) ([]string, error)
	GetPipelineStepCompletionSummaryScoped(ctx context.Context, scope storepkg.ProjectScope, pipelineRunID string) (storepkg.PipelineStepCompletionSummary, error)
	MarkCompensationRunTerminalByJobRunID(ctx context.Context, jobRunID string, status string, output json.RawMessage, errMsg string, finishedAt time.Time) (*domain.CompensationRun, error)
	CountIncompleteCompensationRunsScoped(ctx context.Context, scope storepkg.ProjectScope, pipelineRunID string) (int, error)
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
	CancelNonTerminalStepRunsScoped(ctx context.Context, scope storepkg.ProjectScope, pipelineRunID string, finishedAt time.Time, reason string) (int64, error)
	LockPipelineRunTreesScoped(ctx context.Context, scope storepkg.ProjectScope, ids []string) ([]domain.PipelineRun, error)
	LockPipelineRunsOfJobRunsScoped(ctx context.Context, scope storepkg.TenantScope, jobRunIDs []string) error
	LockPipelineRunsOfBulkCancelScoped(ctx context.Context, scope storepkg.TenantScope, f storepkg.BulkCancelFilter) error
	BulkCancelRunsScoped(ctx context.Context, scope storepkg.TenantScope, ids []string, finishedAt time.Time, reason string) ([]storepkg.BulkCancelResult, error)
	BulkCancelByFilterScoped(ctx context.Context, scope storepkg.TenantScope, f storepkg.BulkCancelFilter, now time.Time, reason string) ([]string, error)
	GetRunsByIDsScoped(ctx context.Context, scope storepkg.TenantScope, ids []string) (map[string]*domain.JobRun, error)
	ListCanceledStepJobIDsScoped(ctx context.Context, scope storepkg.ProjectScope, pipelineRunID string) ([]string, error)
	CancelJobRunsByPipelineRunScoped(ctx context.Context, scope storepkg.ProjectScope, pipelineRunID string, finishedAt time.Time, reason string) (int64, error)
	CancelEventTriggersByPipelineRunScoped(ctx context.Context, scope storepkg.TenantScope, pipelineRunID string) (int64, error)
	SkipStepRunsByRefs(ctx context.Context, pipelineRunID string, refs []string, finishedAt time.Time) (int64, error)
	GetStepOutputsScoped(ctx context.Context, scope storepkg.ProjectScope, pipelineRunID string, stepRefs []string) (map[string]json.RawMessage, error)
	ListStepsByPipelineVersionScoped(ctx context.Context, scope storepkg.ProjectScope, pipelineID string, version int) ([]domain.PipelineStep, error)
	GetPipelineScoped(ctx context.Context, scope storepkg.ProjectScope, id string) (*domain.Pipeline, error)
	GetStepRunByPipelineRunAndRefScoped(ctx context.Context, scope storepkg.ProjectScope, pipelineRunID, stepRef string) (*domain.PipelineStepRun, error)
	CreatePipelineStepApproval(ctx context.Context, approval *domain.PipelineStepApproval) error
	GetPipelineStepApprovalByStepRunIDScoped(ctx context.Context, scope storepkg.ProjectScope, stepRunID string) (*domain.PipelineStepApproval, error)
	// GetPipelineStepApprovalByStepRunID is read by the timer that decides a cost gate, which finds the
	// approval before it knows the project.
	GetPipelineStepApprovalByStepRunID(ctx context.Context, stepRunID string) (*domain.PipelineStepApproval, error)
	UpdatePipelineStepApproval(ctx context.Context, id string, status string, approvedBy string, approvedAt *time.Time, errMsg string) error
	AppendAuditEvents(ctx context.Context, events ...*domain.AuditEvent) error
	UpdateRunStatus(ctx context.Context, id string, from, to domain.RunStateName, fields map[string]any) error
	// The dependency listener learns a job from a notification that names no project.
	ListDependentsByDependencyJob(ctx context.Context, dependsOnJobID string) ([]domain.JobDependency, error)
	ListWaitingRunsByJobIDs(ctx context.Context, jobIDs []string, limit int) ([]domain.JobRun, error)
	ListRunsWithSatisfiedDependencies(ctx context.Context, runs []domain.JobRun) ([]string, error)
	GetPipelineRunsByParentScoped(ctx context.Context, scope storepkg.ProjectScope, parentPipelineRunID string) ([]domain.PipelineRun, error)
	GetEventTriggerByStepRunIDScoped(ctx context.Context, scope storepkg.ProjectScope, stepRunID string) (*domain.EventTrigger, error)
	GetEventTriggerByEventKeyScoped(ctx context.Context, scope storepkg.ProjectScope, eventKey string) (*domain.EventTrigger, error)
	ListPipelineEnvironmentIDs(ctx context.Context, scope storepkg.ProjectScope, pipelineID string, version int) ([]string, error)
	UpdateEventTriggerStatus(ctx context.Context, id string, status string, responsePayload json.RawMessage, receivedAt *time.Time, errMsg string) error
	GetPipelineSnapshotScoped(ctx context.Context, scope storepkg.ProjectScope, id string) (*domain.PipelineSnapshot, error)
	ListStepRunsWithCounts(ctx context.Context, scope storepkg.ProjectScope, pipelineRunID string) ([]domain.PipelineStepRun, error)
	ReopenStepRuns(ctx context.Context, scope storepkg.ProjectScope, pipelineRunID string, reopen []storepkg.StepReopen, uncount map[string]int) (int64, error)
}

// NewStepCallback creates a new step callback handler for pipeline progression.
func NewStepCallback(store CallbackStore, engine *PipelineEngine, logger *slog.Logger) *StepCallback {
	if logger == nil {
		logger = slog.Default()
	}

	callback := &StepCallback{
		store:     store,
		engine:    engine,
		logger:    logger,
		snapshots: newSnapshotCache(),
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

	if handled, err := s.handleCompensationJobTerminal(ctx, run); handled || err != nil {
		return err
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
	inSteps, alone := lo.FilterReject(runs, func(run *domain.JobRun, _ int) bool {
		return run != nil && run.PipelineStepRunID != "" && run.Status.IsFinal() && !isCompensationJobRun(run)
	})
	// A caller's transaction cannot outlive a group that fails in it.
	if s.effects != nil || heldTransaction(ctx) {
		inSteps, alone = nil, runs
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

// loadDefinition reads step definitions from the snapshot when available,
// falling back to the live pipeline_version_steps table for pre-snapshot runs.
func (s *StepCallback) loadDefinition(ctx context.Context, wfRun *domain.PipelineRun) (*definition, error) {
	if wfRun.PipelineSnapshotID != "" {
		d, err := s.snapshotDefinition(ctx, wfRun)
		switch {
		case err == nil:
			return d, nil
		case !errors.Is(err, storepkg.ErrPipelineSnapshotNotFound):
			s.logger.Warn("failed to load snapshot, falling back to live table",
				"pipeline_run_id", wfRun.ID, "snapshot_id", wfRun.PipelineSnapshotID, "error", err)
		}
	}

	// Fallback: read from live pipeline_version_steps table.
	steps, err := s.listStepsByPipelineVersion(ctx, wfRun.ProjectID, wfRun.PipelineID, wfRun.PipelineVersion) //nolint:nilaway // A locked step comes with its run: lockStep returns both or neither.
	if err != nil {
		return nil, fmt.Errorf("list steps by pipeline version: %w", err)
	}
	return newDefinition(steps), nil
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

// acceptsEmit reports whether the output of a step may resolve a wait.
func (s *StepCallback) acceptsEmit(trigger *domain.EventTrigger, output json.RawMessage) (bool, error) {
	if len(trigger.FilterExpr) == 0 {
		return true, nil
	}
	if s.waitFilter == nil {
		return false, nil
	}
	return s.waitFilter(trigger.FilterExpr, output)
}

func approvalAuditActor(actor string) (actorID, actorType string) {
	if actor == "" {
		return actorSystem, actorSystem
	}
	if actor == actorSystem {
		return actor, actorSystem
	}
	if strings.HasPrefix(actor, "system:") {
		return actor, actorSystem
	}
	if strings.HasPrefix(actor, "apikey:") {
		return actor, "api_key"
	}
	return actor, "user"
}

// recordApproval appends the audit event of a decided approval in the decision's own transaction, so
// both are stored or neither is.
func (s *StepCallback) recordApproval(
	ctx context.Context,
	wfRun *domain.PipelineRun,
	stepRun *domain.PipelineStepRun,
	approval *domain.PipelineStepApproval,
	actor,
	action,
	decision,
	reason string,
) error {
	details := map[string]any{
		keyPipelineRunID: wfRun.ID,
		keyPipelineID:    wfRun.PipelineID,
		keyStepRef:       stepRun.StepRef,
		keyStepRunID:     stepRun.ID,
		keyDecision:      decision,
	}
	if reason != "" {
		details["reason"] = reason
	}
	detailsJSON, err := json.Marshal(details)
	if err != nil {
		return fmt.Errorf("encode approval audit details: %w", err)
	}

	actorID, actorType := approvalAuditActor(actor)
	return s.record(ctx, s.store, &domain.AuditEvent{
		ProjectID:    wfRun.ProjectID,
		ActorID:      actorID,
		ActorType:    actorType,
		Action:       action,
		ResourceType: "pipeline_step_approval",
		ResourceID:   approval.ID,
		Details:      detailsJSON,
	})
}

// finishJobStep records the end of the step that run executed and advances its
// pipeline run.
func (s *StepCallback) finishJobStep(ctx context.Context, run *domain.JobRun) error {
	wfRun, stepRun, err := s.store.LockPipelineStepByJobRunID(ctx, run.ID)
	if err != nil {
		return fmt.Errorf("lock pipeline step of job run: %w", err)
	}
	if stepRun == nil || stepRun.Status.IsTerminal() {
		return nil
	}
	wc, err := s.wfCtxFor(ctx, wfRun)
	if err != nil {
		return fmt.Errorf("load pipeline context: %w", err)
	}
	return s.finishSteps(ctx, []finishedStep{s.jobStepEnd(wc, run, stepRun)})
}

// jobStepEnd is the end of the step stepRun, executed by the job run run. It
// applies the output transform of the step and moves stepRun to its final state
// in memory.
//
//nolint:gocognit,nestif // Decides how a job run finalizes its step; the finalize path stays whole.
func (s *StepCallback) jobStepEnd(wc *wfCtx, run *domain.JobRun, stepRun *domain.PipelineStepRun) finishedStep {
	stepStatus, fields := mapRunStatusToStepStatus(run)

	// Apply output transformation for completed steps before persisting.
	if stepStatus == domain.StepCompleted {
		if rawOut, ok := fields["output"].(json.RawMessage); ok && len(rawOut) > 0 {
			if step, ok := wc.stepByRef[stepRun.StepRef]; ok && step.OutputTransform != "" {
				transformed, transformErr := ApplyOutputTransform(rawOut, step.OutputTransform)
				if transformErr != nil {
					s.logger.Warn("output transform failed, keeping original output",
						"step_ref", stepRun.StepRef, "transform", step.OutputTransform, "error", transformErr)
				} else {
					fields["output"] = transformed
				}
			}
		}
	}

	from := stepRun.Status
	finishedAt := time.Now()
	stepRun.Status = stepStatus
	stepRun.FinishedAt = &finishedAt
	if out, ok := fields["output"].(json.RawMessage); ok {
		stepRun.Output = out
	}
	if stepErr, ok := fields[fieldError].(string); ok {
		stepRun.Error = stepErr
	}

	root, finished := s.outside(), *stepRun
	return finishedStep{
		wc: wc, step: finished, from: from,
		counted: func(ctx context.Context) {
			// Auto-emit event if step has event_emit_key configured.
			if finished.Status == domain.StepCompleted {
				root.tryEmitEvent(ctx, &finished, wc)
			}
		},
	}
}

func (s *StepCallback) handleCompensationJobTerminal(ctx context.Context, run *domain.JobRun) (bool, error) {
	if !isCompensationJobRun(run) {
		return false, nil
	}

	status := domain.CompensationCompleted
	errMsg := run.Error
	if run.Status != domain.RunStateCompleted {
		status = domain.CompensationFailed
		if errMsg == "" {
			errMsg = fmt.Sprintf("compensation job ended with status %s", run.Status)
		}
	}

	finishedAt := time.Now()
	compRun, err := s.store.MarkCompensationRunTerminalByJobRunID(ctx, run.ID, status, run.Result, errMsg, finishedAt)
	if err != nil {
		return true, fmt.Errorf("mark compensation run terminal: %w", err)
	}

	if status == domain.CompensationFailed {
		if err := s.setPipelineRunStatus(ctx, run.ProjectID, compRun.PipelineRunID, domain.WfStatusCompensating, domain.WfStatusCompensationFailed, map[string]any{
			fieldFinishedAt: finishedAt,
			fieldError:      errMsg,
		}); err != nil {
			return true, fmt.Errorf("mark pipeline compensation failed: %w", err)
		}
		return true, nil
	}

	scope, err := projectScopeOf(run.ProjectID)
	if err != nil {
		return true, err
	}
	remaining, err := s.store.CountIncompleteCompensationRunsScoped(ctx, scope, compRun.PipelineRunID)
	if err != nil {
		return true, fmt.Errorf("count incomplete compensation runs: %w", err)
	}
	if remaining == 0 {
		if err := s.setPipelineRunStatus(ctx, run.ProjectID, compRun.PipelineRunID, domain.WfStatusCompensating, domain.WfStatusCompensated, map[string]any{
			fieldFinishedAt: finishedAt,
		}); err != nil {
			return true, fmt.Errorf("mark pipeline compensated: %w", err)
		}
	}

	return true, nil
}

func isCompensationJobRun(run *domain.JobRun) bool {
	if run == nil {
		return false
	}
	if run.Metadata == nil {
		return false
	}
	return run.Metadata[domain.RunMetadataCompensationRunID] != ""
}

func (s *StepCallback) finishEventStep(ctx context.Context, trigger *domain.EventTrigger) error {
	wfRun, stepRun, err := s.store.LockPipelineStep(ctx, trigger.PipelineStepRunID)
	if err != nil {
		return fmt.Errorf("get step run for event trigger: %w", err)
	}
	if stepRun == nil {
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
// when something else wrote its end, and a completed step emits its event.
func (s *StepCallback) endedStep(wc *wfCtx, step domain.PipelineStepRun, writtenBefore bool) func(context.Context) {
	root := s.outside()
	return func(ctx context.Context) {
		if writtenBefore {
			recordPipelineStepDuration(ctx, pipelineStepKind(wc, &step), pipelineStepOutcome(step.Status), step.StartedAt, time.Now())
		}
		if step.Status == domain.StepCompleted {
			root.tryEmitEvent(ctx, &step, wc)
		}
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
	steps, err := s.store.ListPipelineStepRunsByIDs(ctx, stepRunIDs)
	if err != nil {
		return fmt.Errorf("get ended step runs: %w", err)
	}
	runIDs := lo.Uniq(lo.Map(steps, func(sr domain.PipelineStepRun, _ int) string { return sr.PipelineRunID }))
	if len(runIDs) == 0 {
		return nil
	}
	runs, err := s.store.LockPipelineRuns(ctx, runIDs)
	if err != nil {
		return fmt.Errorf("lock pipeline runs: %w", err)
	}
	contexts := make(map[string]*wfCtx, len(runs))
	for i := range runs {
		wc, err := s.wfCtxFor(ctx, &runs[i])
		if err != nil {
			return fmt.Errorf("load pipeline context: %w", err)
		}
		contexts[runs[i].ID] = wc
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

// tryEmitEvent uses the cached step definitions to check if a completed step
// has event_emit_key configured, and auto-emits an event if so. Non-fatal on failure.
func (s *StepCallback) tryEmitEvent(ctx context.Context, stepRun *domain.PipelineStepRun, wc *wfCtx) {
	step, ok := wc.stepByRef[stepRun.StepRef]
	if !ok {
		return
	}
	s.emitEventIfConfigured(ctx, stepRun, &step, wc.run)
}

// emitEventIfConfigured checks if a step has event_emit_key set and if so,
// auto-resolves a matching waiting trigger with the step's output.
// The event_emit_key is template-rendered using the pipeline run payload.
//
//nolint:cyclop,gocognit,gocyclo,maintidx // Resolves a waiting trigger and resumes its step or run; the delivery path stays whole.
func (s *StepCallback) emitEventIfConfigured(ctx context.Context, stepRun *domain.PipelineStepRun, step *domain.PipelineStep, wfRun *domain.PipelineRun) {
	if step == nil || step.EventEmitKey == "" {
		return
	}

	emitKey := renderStringTemplate(step.EventEmitKey, wfRun.Payload)
	if emitKey == "" {
		return
	}
	if wfRun == nil || wfRun.ProjectID == "" {
		s.logger.Error("emit event: missing pipeline project scope", "event_key", emitKey)
		return
	}

	scope, err := projectScopeOf(wfRun.ProjectID)
	if err != nil {
		s.logger.Error("emit event: invalid pipeline project scope", "event_key", emitKey, "error", err)
		return
	}
	trigger, err := s.store.GetEventTriggerByEventKeyScoped(ctx, scope, emitKey)
	if err != nil {
		s.logger.Error("emit event: failed to get trigger", "event_key", emitKey, "error", err)
		return
	}
	if trigger == nil || trigger.Status != domain.EventTriggerStatusWaiting {
		return
	}
	if !s.emitReachesWait(ctx, wfRun, trigger) {
		return
	}
	if match, err := s.acceptsEmit(trigger, stepRun.Output); err != nil || !match {
		s.logger.Info("emit event: output does not match the wait's filter",
			"event_key", emitKey, "trigger_id", trigger.ID, "step_ref", step.StepRef, "error", err)
		return
	}

	now := time.Now()
	if err := s.store.UpdateEventTriggerStatus(ctx, trigger.ID, domain.EventTriggerStatusReceived, stepRun.Output, &now, ""); err != nil {
		s.logger.Error("emit event: failed to resolve trigger", "event_key", emitKey, "trigger_id", trigger.ID, "error", err)
		return
	}

	// Update the in-memory trigger so OnEventReceived sees the correct state.
	trigger.Status = domain.EventTriggerStatusReceived
	trigger.ResponsePayload = stepRun.Output
	trigger.ReceivedAt = &now

	// Resume the waiting step/run; without this, the target step stays
	// in 'waiting' until the reconciliation reaper picks it up.
	switch trigger.SourceType {
	case domain.EventSourcePipelineStep:
		if err := s.OnEventReceived(ctx, trigger); err != nil {
			s.logger.Error("emit event: failed to resume waiting step", "event_key", emitKey, "trigger_id", trigger.ID, "error", err)
		}
	case domain.EventSourceJobRun:
		if trigger.JobRunID != "" {
			if err := s.store.UpdateRunStatus(ctx, trigger.JobRunID, domain.RunStateWaiting, domain.RunStateQueued, nil); err != nil {
				s.logger.Error("emit event: failed to re-queue job run", "event_key", emitKey, "job_run_id", trigger.JobRunID, "error", err)
			}
		}
	}

	s.logger.Info("auto-emitted event on step completion", "step_ref", step.StepRef, "event_key", emitKey, "trigger_id", trigger.ID)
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
