package workflow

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
	engine        *WorkflowEngine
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
	LockWorkflowStepsByJobRunIDs(ctx context.Context, jobRunIDs []string) ([]domain.WorkflowRun, []domain.WorkflowStepRun, error)
	// ReceiveEventsAndCompleteSteps receives the event waits of many workflow
	// steps in a fixed number of statements.
	ReceiveEventsAndCompleteSteps(ctx context.Context, scope storepkg.TenantScope, waits []storepkg.EventStepWait, payload json.RawMessage, receivedAt time.Time, sentBy string) ([]storepkg.EventStepWait, error)
	// RetryStepAdvances records that the transition of some steps has to run again.
	RetryStepAdvances(ctx context.Context, stepRunIDs []string, failures int, cause string, delay time.Duration) error
	// CompleteFinishedWorkflowRuns completes the finished workflow runs of a
	// project in one statement.
	CompleteFinishedWorkflowRuns(ctx context.Context, scope storepkg.ProjectScope, runs []storepkg.WorkflowRunHeld, finishedAt time.Time) ([]string, error)
	GetWorkflowStepCompletionSummaryScoped(ctx context.Context, scope storepkg.ProjectScope, workflowRunID string) (storepkg.WorkflowStepCompletionSummary, error)
	MarkCompensationRunTerminalByJobRunID(ctx context.Context, jobRunID string, status string, output json.RawMessage, errMsg string, finishedAt time.Time) (*domain.CompensationRun, error)
	CountIncompleteCompensationRunsScoped(ctx context.Context, scope storepkg.ProjectScope, workflowRunID string) (int, error)
	CreateWorkflowStepDecisions(ctx context.Context, decisions []*domain.WorkflowStepDecision) error
	GetStepRunByJobRunID(ctx context.Context, jobRunID string) (*domain.WorkflowStepRun, error)
	GetWorkflowStepRun(ctx context.Context, id string) (*domain.WorkflowStepRun, error)
	GetWorkflowStepRunScoped(ctx context.Context, scope storepkg.ProjectScope, id string) (*domain.WorkflowStepRun, error)
	UpdateStepRunStatusScoped(ctx context.Context, scope storepkg.ProjectScope, id string, status domain.StepRunStatus, fields map[string]any) error
	UpdateStepRunStatusFrom(ctx context.Context, id string, from, to domain.StepRunStatus, fields map[string]any) error
	LockWorkflowRuns(ctx context.Context, ids []string) ([]domain.WorkflowRun, error)
	LockWorkflowStep(ctx context.Context, stepRunID string) (*domain.WorkflowRun, *domain.WorkflowStepRun, error)
	LockWorkflowStepByJobRunID(ctx context.Context, jobRunID string) (*domain.WorkflowRun, *domain.WorkflowStepRun, error)
	ResolveStepRuns(ctx context.Context, steps []storepkg.StepResolution) (map[string]*storepkg.StepAdvance, error)
	ListUncountedStepRunsScoped(ctx context.Context, scope storepkg.ProjectScope, workflowRunID string) ([]domain.WorkflowStepRun, error)
	// ListWorkflowStepRunsByIDs and GetWorkflowRun are the reads that learn a row's project from its id.
	ListWorkflowStepRunsByIDs(ctx context.Context, ids []string) ([]domain.WorkflowStepRun, error)
	GetWorkflowRun(ctx context.Context, id string) (*domain.WorkflowRun, error)
	GetWorkflowRunScoped(ctx context.Context, scope storepkg.ProjectScope, id string) (*domain.WorkflowRun, error)
	UpdateWorkflowRunStatusScoped(ctx context.Context, scope storepkg.ProjectScope, id string, from, to domain.WorkflowRunStatus, fields map[string]any) error
	ListStepRunsByWorkflowRunScoped(ctx context.Context, scope storepkg.TenantScope, workflowRunID string, limit int, cursor *domain.PageCursor) ([]domain.WorkflowStepRun, error)
	ListRunnableStepRunsByWorkflowRunScoped(ctx context.Context, scope storepkg.ProjectScope, workflowRunID string, limit int) ([]domain.WorkflowStepRun, error)
	ListRunningStepRunsByWorkflowRunScoped(ctx context.Context, scope storepkg.ProjectScope, workflowRunID string, limit int) ([]domain.WorkflowStepRun, error)
	ListStepRunStatusesByWorkflowRunScoped(ctx context.Context, scope storepkg.ProjectScope, workflowRunID string) (map[string]domain.StepRunStatus, error)
	CancelNonTerminalStepRunsScoped(ctx context.Context, scope storepkg.ProjectScope, workflowRunID string, finishedAt time.Time, reason string) (int64, error)
	LockWorkflowRunTreesScoped(ctx context.Context, scope storepkg.ProjectScope, ids []string) ([]domain.WorkflowRun, error)
	LockWorkflowRunsOfJobRunsScoped(ctx context.Context, scope storepkg.TenantScope, jobRunIDs []string) error
	LockWorkflowRunsOfBulkCancelScoped(ctx context.Context, scope storepkg.TenantScope, f storepkg.BulkCancelFilter) error
	BulkCancelRunsScoped(ctx context.Context, scope storepkg.TenantScope, ids []string, finishedAt time.Time, reason string) ([]storepkg.BulkCancelResult, error)
	BulkCancelByFilterScoped(ctx context.Context, scope storepkg.TenantScope, f storepkg.BulkCancelFilter, now time.Time, reason string) ([]string, error)
	GetRunsByIDsScoped(ctx context.Context, scope storepkg.TenantScope, ids []string) (map[string]*domain.JobRun, error)
	ListCanceledStepJobIDsScoped(ctx context.Context, scope storepkg.ProjectScope, workflowRunID string) ([]string, error)
	CancelJobRunsByWorkflowRunScoped(ctx context.Context, scope storepkg.ProjectScope, workflowRunID string, finishedAt time.Time, reason string) (int64, error)
	CancelEventTriggersByWorkflowRunScoped(ctx context.Context, scope storepkg.TenantScope, workflowRunID string) (int64, error)
	SkipStepRunsByRefs(ctx context.Context, workflowRunID string, refs []string, finishedAt time.Time) (int64, error)
	GetStepOutputsScoped(ctx context.Context, scope storepkg.ProjectScope, workflowRunID string, stepRefs []string) (map[string]json.RawMessage, error)
	ListStepsByWorkflowVersionScoped(ctx context.Context, scope storepkg.ProjectScope, workflowID string, version int) ([]domain.WorkflowStep, error)
	GetWorkflowScoped(ctx context.Context, scope storepkg.ProjectScope, id string) (*domain.Workflow, error)
	GetStepRunByWorkflowRunAndRefScoped(ctx context.Context, scope storepkg.ProjectScope, workflowRunID, stepRef string) (*domain.WorkflowStepRun, error)
	CreateWorkflowStepApproval(ctx context.Context, approval *domain.WorkflowStepApproval) error
	GetWorkflowStepApprovalByStepRunIDScoped(ctx context.Context, scope storepkg.ProjectScope, stepRunID string) (*domain.WorkflowStepApproval, error)
	// GetWorkflowStepApprovalByStepRunID is read by the timer that decides a cost gate, which finds the
	// approval before it knows the project.
	GetWorkflowStepApprovalByStepRunID(ctx context.Context, stepRunID string) (*domain.WorkflowStepApproval, error)
	UpdateWorkflowStepApproval(ctx context.Context, id string, status string, approvedBy string, approvedAt *time.Time, errMsg string) error
	AppendAuditEvents(ctx context.Context, events ...*domain.AuditEvent) error
	UpdateRunStatus(ctx context.Context, id string, from, to domain.RunStateName, fields map[string]any) error
	// The dependency listener learns a job from a notification that names no project.
	ListDependentsByDependencyJob(ctx context.Context, dependsOnJobID string) ([]domain.JobDependency, error)
	ListWaitingRunsByJobIDs(ctx context.Context, jobIDs []string, limit int) ([]domain.JobRun, error)
	ListRunsWithSatisfiedDependencies(ctx context.Context, runs []domain.JobRun) ([]string, error)
	GetWorkflowRunsByParentScoped(ctx context.Context, scope storepkg.ProjectScope, parentWorkflowRunID string) ([]domain.WorkflowRun, error)
	GetEventTriggerByStepRunIDScoped(ctx context.Context, scope storepkg.ProjectScope, stepRunID string) (*domain.EventTrigger, error)
	GetEventTriggerByEventKeyScoped(ctx context.Context, scope storepkg.ProjectScope, eventKey string) (*domain.EventTrigger, error)
	ListWorkflowEnvironmentIDs(ctx context.Context, scope storepkg.ProjectScope, workflowID string, version int) ([]string, error)
	UpdateEventTriggerStatus(ctx context.Context, id string, status string, responsePayload json.RawMessage, receivedAt *time.Time, errMsg string) error
	GetWorkflowSnapshotScoped(ctx context.Context, scope storepkg.ProjectScope, id string) (*domain.WorkflowSnapshot, error)
	ListStepRunsWithCounts(ctx context.Context, scope storepkg.ProjectScope, workflowRunID string) ([]domain.WorkflowStepRun, error)
	ReopenStepRuns(ctx context.Context, scope storepkg.ProjectScope, workflowRunID string, reopen []storepkg.StepReopen, uncount map[string]int) (int64, error)
}

// NewStepCallback creates a new step callback handler for workflow progression.
func NewStepCallback(store CallbackStore, engine *WorkflowEngine, logger *slog.Logger) *StepCallback {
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

// wfCtx is a workflow run with the steps it was started from. Everything but run
// is shared between callbacks and read only.
type wfCtx struct {
	run        *domain.WorkflowRun
	steps      []domain.WorkflowStep
	stepByRef  map[string]domain.WorkflowStep
	stepIndex  map[string]int
	dependents map[string][]string
}

// WithDefinitionCache makes the callback read workflow versions through cache.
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
	ctx, span := otel.Tracer("strait").Start(ctx, "workflow.OnJobRunTerminal")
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

	if run.WorkflowStepRunID == "" {
		return nil
	}

	if err := s.finishRun(ctx, run); err != nil {
		s.logger.Error("failed to advance workflow for job run", "job_run_id", run.ID, "error", err)
		s.scheduleStepRetry(ctx, []string{run.WorkflowStepRunID}, err)
		return fmt.Errorf("advance workflow for job run %s: %w", run.ID, err)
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
		return run != nil && run.WorkflowStepRunID != "" && run.Status.IsFinal() && !isCompensationJobRun(run)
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

// OnEventReceived handles progression when an external event is received for a workflow step.
func (s *StepCallback) OnEventReceived(ctx context.Context, trigger *domain.EventTrigger) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "workflow.OnEventReceived")
	defer span.End()

	if trigger == nil {
		return nil
	}
	isWorkflowStepEvent := trigger.SourceType == domain.EventSourceWorkflowStep
	hasStepRunID := trigger.WorkflowStepRunID != ""
	if !isWorkflowStepEvent || !hasStepRunID {
		return nil
	}

	return s.inTransition(ctx, func(ctx context.Context, s *StepCallback) error {
		return s.finishEventStep(ctx, trigger)
	})
}

// OnStepCompleted handles workflow progression after a step is externally completed
// (e.g., by a sleep's timer). The step must already be in a terminal state.
func (s *StepCallback) OnStepCompleted(ctx context.Context, workflowRunID, stepRunID string) {
	ctx, span := otel.Tracer("strait").Start(ctx, "workflow.OnStepCompleted")
	defer span.End()

	if err := s.advanceEndedSteps(ctx, []string{stepRunID}); err != nil {
		s.logger.Error("OnStepCompleted: failed to advance workflow",
			"workflow_run_id", workflowRunID, "step_run_id", stepRunID, "error", err)
	}
}

// OnStepFailed handles workflow progression after a step fails, respecting the
// step's on_failure policy.
func (s *StepCallback) OnStepFailed(ctx context.Context, workflowRunID, stepRunID string) {
	ctx, span := otel.Tracer("strait").Start(ctx, "workflow.OnStepFailed")
	defer span.End()

	if err := s.advanceEndedSteps(ctx, []string{stepRunID}); err != nil {
		s.logger.Error("OnStepFailed: failed to handle step failure",
			"workflow_run_id", workflowRunID, "step_run_id", stepRunID, "error", err)
	}
}

func (s *StepCallback) loadWfCtx(ctx context.Context, workflowRunID string) (*wfCtx, error) {
	wfRun, err := s.store.GetWorkflowRun(ctx, workflowRunID)
	if err != nil {
		return nil, fmt.Errorf("get workflow run: %w", err)
	}
	if wfRun == nil {
		return nil, fmt.Errorf("workflow run not found: %s", workflowRunID)
	}
	return s.wfCtxFor(ctx, wfRun)
}

func (s *StepCallback) wfCtxFor(ctx context.Context, wfRun *domain.WorkflowRun) (*wfCtx, error) {
	d, err := s.loadDefinition(ctx, wfRun)
	if err != nil {
		return nil, err
	}
	return &wfCtx{run: wfRun, steps: d.steps, stepByRef: d.stepByRef, stepIndex: d.stepIndex, dependents: d.dependents}, nil
}

// loadDefinition reads step definitions from the snapshot when available,
// falling back to the live workflow_version_steps table for pre-snapshot runs.
func (s *StepCallback) loadDefinition(ctx context.Context, wfRun *domain.WorkflowRun) (*definition, error) {
	if wfRun.WorkflowSnapshotID != "" {
		d, err := s.snapshotDefinition(ctx, wfRun)
		switch {
		case err == nil:
			return d, nil
		case !errors.Is(err, storepkg.ErrWorkflowSnapshotNotFound):
			s.logger.Warn("failed to load snapshot, falling back to live table",
				"workflow_run_id", wfRun.ID, "snapshot_id", wfRun.WorkflowSnapshotID, "error", err)
		}
	}

	// Fallback: read from live workflow_version_steps table.
	steps, err := s.listStepsByWorkflowVersion(ctx, wfRun.ProjectID, wfRun.WorkflowID, wfRun.WorkflowVersion) //nolint:nilaway // A locked step comes with its run: lockStep returns both or neither.
	if err != nil {
		return nil, fmt.Errorf("list steps by workflow version: %w", err)
	}
	return newDefinition(steps), nil
}

// listStepsByWorkflowVersion reads the steps of a version of a workflow of the project. The cache is
// keyed by the workflow, which belongs to one project, so a project that is not the workflow's loads
// nothing into it.
func (s *StepCallback) listStepsByWorkflowVersion(ctx context.Context, projectID, workflowID string, version int) ([]domain.WorkflowStep, error) {
	key := workflowStepsVersionKey{WorkflowID: workflowID, Version: version}
	loader := func(loadCtx context.Context, loadKey workflowStepsVersionKey) ([]domain.WorkflowStep, error) {
		scope, err := projectScopeOf(projectID)
		if err != nil {
			return nil, err
		}
		steps, err := s.store.ListStepsByWorkflowVersionScoped(loadCtx, scope, loadKey.WorkflowID, loadKey.Version)
		if err != nil {
			return nil, err
		}
		return domain.CloneWorkflowSteps(steps), nil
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

func (s *StepCallback) emitApprovalAuditEvent(
	ctx context.Context,
	wfRun *domain.WorkflowRun,
	stepRun *domain.WorkflowStepRun,
	approval *domain.WorkflowStepApproval,
	actor,
	action,
	decision,
	reason string,
) {
	if wfRun == nil || stepRun == nil || approval == nil {
		return
	}

	details := map[string]any{
		keyWorkflowRunID: wfRun.ID,
		keyWorkflowID:    wfRun.WorkflowID,
		keyStepRef:       stepRun.StepRef,
		keyStepRunID:     stepRun.ID,
		keyDecision:      decision,
	}
	if reason != "" {
		details["reason"] = reason
	}

	detailsJSON, err := json.Marshal(details)
	if err != nil {
		s.logger.Warn("failed to marshal approval audit event details",
			"approval_id", approval.ID,
			"action", action,
			"error", err)
		return
	}

	actorID, actorType := approvalAuditActor(actor)
	event := &domain.AuditEvent{
		ProjectID:    wfRun.ProjectID,
		ActorID:      actorID,
		ActorType:    actorType,
		Action:       action,
		ResourceType: "workflow_step_approval",
		ResourceID:   approval.ID,
		Details:      detailsJSON,
	}
	root := s.outside()
	s.after(ctx, func(ctx context.Context) {
		if err := root.store.AppendAuditEvents(ctx, event); err != nil {
			root.logger.Warn("failed to create approval audit event",
				"approval_id", event.ResourceID,
				"action", event.Action,
				"error", err)
		}
	})
}

// finishJobStep records the end of the step that run executed and advances its
// workflow run.
func (s *StepCallback) finishJobStep(ctx context.Context, run *domain.JobRun) error {
	wfRun, stepRun, err := s.store.LockWorkflowStepByJobRunID(ctx, run.ID)
	if err != nil {
		return fmt.Errorf("lock workflow step of job run: %w", err)
	}
	if stepRun == nil || stepRun.Status.IsTerminal() {
		return nil
	}
	wc, err := s.wfCtxFor(ctx, wfRun)
	if err != nil {
		return fmt.Errorf("load workflow context: %w", err)
	}
	return s.finishSteps(ctx, []finishedStep{s.jobStepEnd(wc, run, stepRun)})
}

// jobStepEnd is the end of the step stepRun, executed by the job run run. It
// applies the output transform of the step and moves stepRun to its final state
// in memory.
//
//nolint:gocognit,nestif // Decides how a job run finalizes its step; the finalize path stays whole.
func (s *StepCallback) jobStepEnd(wc *wfCtx, run *domain.JobRun, stepRun *domain.WorkflowStepRun) finishedStep {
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
		if err := s.setWorkflowRunStatus(ctx, run.ProjectID, compRun.WorkflowRunID, domain.WfStatusCompensating, domain.WfStatusCompensationFailed, map[string]any{
			fieldFinishedAt: finishedAt,
			fieldError:      errMsg,
		}); err != nil {
			return true, fmt.Errorf("mark workflow compensation failed: %w", err)
		}
		return true, nil
	}

	scope, err := projectScopeOf(run.ProjectID)
	if err != nil {
		return true, err
	}
	remaining, err := s.store.CountIncompleteCompensationRunsScoped(ctx, scope, compRun.WorkflowRunID)
	if err != nil {
		return true, fmt.Errorf("count incomplete compensation runs: %w", err)
	}
	if remaining == 0 {
		if err := s.setWorkflowRunStatus(ctx, run.ProjectID, compRun.WorkflowRunID, domain.WfStatusCompensating, domain.WfStatusCompensated, map[string]any{
			fieldFinishedAt: finishedAt,
		}); err != nil {
			return true, fmt.Errorf("mark workflow compensated: %w", err)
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
	wfRun, stepRun, err := s.store.LockWorkflowStep(ctx, trigger.WorkflowStepRunID)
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
		return fmt.Errorf("load workflow context: %w", err)
	}
	if !from.IsTerminal() {
		now := time.Now()
		stepRun.Status = domain.StepCompleted
		stepRun.FinishedAt = &now
		if len(trigger.ResponsePayload) > 0 {
			stepRun.Output = trigger.ResponsePayload
		}
		startedAt := stepRun.StartedAt
		s.after(ctx, func(ctx context.Context) { recordWorkflowDurableWait(ctx, startedAt, now) })
	}
	return s.finishSteps(ctx, []finishedStep{{
		wc: wc, step: *stepRun, from: from, counted: s.endedStep(wc, *stepRun, from.IsTerminal()),
	}})
}

// endedStep is what follows a step ending by a wait: its duration is recorded
// when something else wrote its end, and a completed step emits its event.
func (s *StepCallback) endedStep(wc *wfCtx, step domain.WorkflowStepRun, writtenBefore bool) func(context.Context) {
	root := s.outside()
	return func(ctx context.Context) {
		if writtenBefore {
			recordWorkflowStepDuration(ctx, workflowStepKind(wc, &step), workflowStepOutcome(step.Status), step.StartedAt, time.Now())
		}
		if step.Status == domain.StepCompleted {
			root.tryEmitEvent(ctx, &step, wc)
		}
	}
}

// advanceEndedSteps advances the workflow runs of steps whose end is already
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

// advanceWrittenSteps advances the workflow runs of steps whose end is written, inside the
// transition the caller holds. Reading and counting take a fixed number of statements however many
// steps there are. writtenBefore says that the end was written by something that did not record
// the step's duration.
func (s *StepCallback) advanceWrittenSteps(ctx context.Context, stepRunIDs []string, writtenBefore bool) error {
	steps, err := s.store.ListWorkflowStepRunsByIDs(ctx, stepRunIDs)
	if err != nil {
		return fmt.Errorf("get ended step runs: %w", err)
	}
	runIDs := lo.Uniq(lo.Map(steps, func(sr domain.WorkflowStepRun, _ int) string { return sr.WorkflowRunID }))
	if len(runIDs) == 0 {
		return nil
	}
	runs, err := s.store.LockWorkflowRuns(ctx, runIDs)
	if err != nil {
		return fmt.Errorf("lock workflow runs: %w", err)
	}
	contexts := make(map[string]*wfCtx, len(runs))
	for i := range runs {
		wc, err := s.wfCtxFor(ctx, &runs[i])
		if err != nil {
			return fmt.Errorf("load workflow context: %w", err)
		}
		contexts[runs[i].ID] = wc
	}
	finished := make([]finishedStep, 0, len(steps))
	for i := range steps {
		wc := contexts[steps[i].WorkflowRunID]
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
func (s *StepCallback) tryEmitEvent(ctx context.Context, stepRun *domain.WorkflowStepRun, wc *wfCtx) {
	step, ok := wc.stepByRef[stepRun.StepRef]
	if !ok {
		return
	}
	s.emitEventIfConfigured(ctx, stepRun, &step, wc.run)
}

// emitEventIfConfigured checks if a step has event_emit_key set and if so,
// auto-resolves a matching waiting trigger with the step's output.
// The event_emit_key is template-rendered using the workflow run payload.
//
//nolint:cyclop,gocognit,gocyclo,maintidx // Resolves a waiting trigger and resumes its step or run; the delivery path stays whole.
func (s *StepCallback) emitEventIfConfigured(ctx context.Context, stepRun *domain.WorkflowStepRun, step *domain.WorkflowStep, wfRun *domain.WorkflowRun) {
	if step == nil || step.EventEmitKey == "" {
		return
	}

	emitKey := renderStringTemplate(step.EventEmitKey, wfRun.Payload)
	if emitKey == "" {
		return
	}
	if wfRun == nil || wfRun.ProjectID == "" {
		s.logger.Error("emit event: missing workflow project scope", "event_key", emitKey)
		return
	}

	scope, err := projectScopeOf(wfRun.ProjectID)
	if err != nil {
		s.logger.Error("emit event: invalid workflow project scope", "event_key", emitKey, "error", err)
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
	case domain.EventSourceWorkflowStep:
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

func (s *StepCallback) recordDecision(ctx context.Context, stepRun *domain.WorkflowStepRun, decisionType, decision, explanation string, details json.RawMessage) {
	if stepRun == nil || stepRun.WorkflowRunID == "" {
		return
	}
	record := &domain.WorkflowStepDecision{
		WorkflowRunID: stepRun.WorkflowRunID,
		StepRunID:     stepRun.ID,
		StepRef:       stepRun.StepRef,
		DecisionType:  decisionType,
		Decision:      decision,
		Explanation:   explanation,
		Details:       details,
	}
	pending := s.effects
	if pending == nil {
		writeDecisions(ctx, s.store, []*domain.WorkflowStepDecision{record})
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
func writeDecisions(ctx context.Context, store CallbackStore, decisions []*domain.WorkflowStepDecision) {
	if len(decisions) == 0 {
		return
	}
	if err := store.CreateWorkflowStepDecisions(ctx, decisions); err != nil {
		slog.WarnContext(ctx, "failed to record step decisions",
			"workflow_run_id", decisions[0].WorkflowRunID, "step_run_id", decisions[0].StepRunID,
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
