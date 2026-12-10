package workflow

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"time"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/telemetry"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	otelTrace "go.opentelemetry.io/otel/trace"
)

// DefaultMaxNestingDepth is the nesting limit when none is specified on the step.
const DefaultMaxNestingDepth = 10

type WorkflowEngine struct {
	store           EngineStore
	queue           EngineQueue
	logger          *slog.Logger
	maxNestingDepth int
	metrics         *telemetry.Metrics
	runInTx         func(ctx context.Context, fn func(s EngineStore) error) error
	stepsCache      *DefinitionCache
	// effects and unbound are set on the copy that writes inside a step transition.
	effects *effects
	unbound *WorkflowEngine
}

type EngineStore interface {
	// GetWorkflow reads a workflow for a trigger that names no project.
	GetWorkflow(ctx context.Context, id string) (*domain.Workflow, error)
	GetWorkflowScoped(ctx context.Context, scope store.ProjectScope, id string) (*domain.Workflow, error)
	ListStepsByWorkflowVersionScoped(ctx context.Context, scope store.ProjectScope, workflowID string, version int) ([]domain.WorkflowStep, error)
	CountRunningWorkflowRunsScoped(ctx context.Context, scope store.ProjectScope, workflowID string) (int, error)
	CreateWorkflowRun(ctx context.Context, run *domain.WorkflowRun) error
	CreateWorkflowStepRun(ctx context.Context, sr *domain.WorkflowStepRun) error
	CreateWorkflowStepApproval(ctx context.Context, approval *domain.WorkflowStepApproval) error
	CreateEventTrigger(ctx context.Context, trigger *domain.EventTrigger) error
	UpdateWorkflowRunStatusScoped(ctx context.Context, scope store.ProjectScope, id string, from, to domain.WorkflowRunStatus, fields map[string]any) error
	UpdateStepRunStatusScoped(ctx context.Context, scope store.ProjectScope, id string, status domain.StepRunStatus, fields map[string]any) error
	ListWorkflowEnvironmentIDs(ctx context.Context, scope store.ProjectScope, workflowID string, version int) ([]string, error)
	GetStepOutputsScoped(ctx context.Context, scope store.ProjectScope, workflowRunID string, stepRefs []string) (map[string]json.RawMessage, error)
	// GetWorkflowRun reads the run a retry names, before its project is known.
	GetWorkflowRun(ctx context.Context, id string) (*domain.WorkflowRun, error)
	GetWorkflowRunScoped(ctx context.Context, scope store.ProjectScope, id string) (*domain.WorkflowRun, error)
	ListStepRunsByWorkflowRunScoped(ctx context.Context, scope store.ProjectScope, workflowRunID string, limit int, cursor *domain.PageCursor) ([]domain.WorkflowStepRun, error)
	GetWorkflowRunsByParentScoped(ctx context.Context, scope store.ProjectScope, parentWorkflowRunID string) ([]domain.WorkflowRun, error)
	GetOrCreateWorkflowSnapshot(ctx context.Context, wf *domain.Workflow, steps []domain.WorkflowStep) (*domain.WorkflowSnapshot, error)
	CopyRunState(ctx context.Context, fromRunID, toRunID string) error
	GetJobCostEstimateScoped(ctx context.Context, scope store.ProjectScope, jobID string) (*domain.JobCostEstimate, error)
	ListEnabledNotificationChannelsScoped(ctx context.Context, scope store.ProjectScope) ([]domain.NotificationChannel, error)
	CreateNotificationDelivery(ctx context.Context, d *domain.NotificationDelivery) error
	LockWorkflowRuns(ctx context.Context, ids []string) ([]domain.WorkflowRun, error)
	StartStepRuns(ctx context.Context, stepRunIDs, jobRunIDs []string, startedAt time.Time) error
}

type EngineQueue interface {
	Enqueue(ctx context.Context, run *domain.JobRun) error
}

// The engine skips routing for a store without these, so the real one is checked here.
var _ workflowCanaryStore = (*store.Queries)(nil)

type workflowCanaryStore interface {
	GetLatestWorkflowCanary(ctx context.Context, scope store.ProjectScope, workflowID string) (*domain.CanaryDeployment, error)
	GetWorkflowVersionScoped(ctx context.Context, scope store.ProjectScope, workflowID string, version int) (*domain.WorkflowVersion, error)
}

// ErrProjectNotRunnable refuses a workflow run in a project that does not exist,
// was deleted or is suspended.
var ErrProjectNotRunnable = errors.New("project is not active for workflow execution")

type projectExecutionStateStore interface {
	IsProjectRunnable(ctx context.Context, scope store.ProjectScope) (bool, error)
}

type bootstrapStore interface {
	CreateWorkflowRunBootstrap(ctx context.Context, run *domain.WorkflowRun, stepRuns []domain.WorkflowStepRun, startedAt time.Time, maxRunning int) error
}

// The run limit holds only through bootstrapStore, so the real store must not
// drop out of it unnoticed.
var _ bootstrapStore = (*store.Queries)(nil)

type rootStepStart struct {
	stepRun *domain.WorkflowStepRun
	step    *domain.WorkflowStep
}

// NewWorkflowEngine creates a new workflow engine for triggering and managing workflow runs.
func NewWorkflowEngine(store EngineStore, queue EngineQueue, logger *slog.Logger) *WorkflowEngine {
	if logger == nil {
		logger = slog.Default()
	}

	e := &WorkflowEngine{
		store:           store,
		queue:           queue,
		logger:          logger,
		maxNestingDepth: DefaultMaxNestingDepth,
	}
	e.runInTx = func(_ context.Context, fn func(s EngineStore) error) error {
		return fn(e.store)
	}
	return e
}

func (e *WorkflowEngine) WithMetrics(m *telemetry.Metrics) *WorkflowEngine {
	e.metrics = m
	return e
}

// WithDefinitionCache makes the engine read workflow versions through cache.
func (e *WorkflowEngine) WithDefinitionCache(cache *DefinitionCache) *WorkflowEngine {
	e.stepsCache = cache
	return e
}

func (e *WorkflowEngine) recordTrigger(ctx context.Context, status string) {
	if e.metrics == nil {
		return
	}
	e.metrics.WorkflowTriggers.Add(ctx, 1, metric.WithAttributes(attribute.String("status", status)))
}

func (e *WorkflowEngine) recordEventTriggerCreated(ctx context.Context, trigger *domain.EventTrigger) {
	if e.metrics == nil {
		return
	}
	e.metrics.EventTriggersCreated.Add(ctx, 1, metric.WithAttributes(
		attribute.String("source_type", trigger.SourceType),
		attribute.String("project_id", trigger.ProjectID),
		attribute.String("trigger_type", trigger.TriggerType),
	))
}

// WithRunInTx overrides the default pass-through transaction runner.
// The provided function must call fn with a transactional EngineStore.
func (e *WorkflowEngine) WithRunInTx(fn func(ctx context.Context, fn func(s EngineStore) error) error) *WorkflowEngine {
	e.runInTx = fn
	return e
}

// WithMaxNestingDepth overrides the default sub-workflow nesting depth limit.
func (e *WorkflowEngine) WithMaxNestingDepth(n int) *WorkflowEngine {
	if n > 0 {
		e.maxNestingDepth = n
	}
	return e
}

func (e *WorkflowEngine) TriggerWorkflow(
	ctx context.Context,
	workflowID, projectID string,
	payload json.RawMessage,
	triggeredBy string,
	stepOverrides []domain.StepOverride,
	extraTags map[string]string,
) (*domain.WorkflowRun, error) {
	return e.triggerWorkflowInternal(ctx, workflowID, projectID, payload, triggeredBy, "", "", stepOverrides, extraTags)
}

// TriggerSubWorkflow triggers a workflow as a child of another workflow run.
func (e *WorkflowEngine) TriggerSubWorkflow(
	ctx context.Context,
	workflowID, projectID string,
	payload json.RawMessage,
	triggeredBy string,
	parentWorkflowRunID string,
	parentStepRunID string,
) (*domain.WorkflowRun, error) {
	return e.triggerWorkflowInternal(ctx, workflowID, projectID, payload, triggeredBy, parentWorkflowRunID, parentStepRunID, nil, nil)
}

// listStepsByWorkflowVersion reads the steps of a version of a workflow of the project. The cache is
// keyed by the workflow, which belongs to one project, so a project that is not the workflow's loads
// nothing into it.
func (e *WorkflowEngine) listStepsByWorkflowVersion(ctx context.Context, projectID, workflowID string, version int) ([]domain.WorkflowStep, error) {
	key := workflowStepsVersionKey{WorkflowID: workflowID, Version: version}
	loader := func(loadCtx context.Context, loadKey workflowStepsVersionKey) ([]domain.WorkflowStep, error) {
		scope, err := projectScopeOf(projectID)
		if err != nil {
			return nil, err
		}
		steps, err := e.store.ListStepsByWorkflowVersionScoped(loadCtx, scope, loadKey.WorkflowID, loadKey.Version)
		if err != nil {
			return nil, err
		}
		return domain.CloneWorkflowSteps(steps), nil
	}
	if e.stepsCache == nil {
		return loader(ctx, key)
	}
	return e.stepsCache.load(ctx, key, loader)
}

func (e *WorkflowEngine) triggerWorkflowInternal(
	ctx context.Context,
	workflowID, projectID string,
	payload json.RawMessage,
	triggeredBy string,
	parentWorkflowRunID string,
	parentStepRunID string,
	stepOverrides []domain.StepOverride,
	extraTags map[string]string,
) (*domain.WorkflowRun, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "workflow.TriggerWorkflow")
	defer span.End()
	telemetry.AddSentryBreadcrumb(ctx, "workflow.state", "workflow trigger requested", map[string]any{
		"workflow_id":            workflowID,
		"project_id":             projectID,
		"triggered_by":           triggeredBy,
		"parent_workflow_run_id": parentWorkflowRunID,
		"parent_step_run_id":     parentStepRunID,
	})
	triggerStatus := "success"
	defer func() {
		e.recordTrigger(ctx, triggerStatus)
	}()

	wf, projectID, skipIfRunning, err := e.loadRunnableWorkflow(ctx, workflowID, projectID)
	if err != nil {
		triggerStatus = "error"
		return nil, err
	}

	prepared, err := e.prepareWorkflowTrigger(ctx, wf, workflowID, stepOverrides)
	if err != nil {
		triggerStatus = "error"
		return nil, err
	}

	wfRun, roots, err := e.createRunnableWorkflowRun(
		ctx,
		wf,
		prepared,
		workflowID,
		projectID,
		payload,
		triggeredBy,
		parentWorkflowRunID,
		parentStepRunID,
		extraTags,
		workflowRunLimit(wf, triggeredBy, skipIfRunning),
	)
	if err != nil {
		triggerStatus = "error"
		return nil, err
	}

	if err := e.startRootWorkflowSteps(ctx, wfRun, roots); err != nil {
		triggerStatus = "error"
		return nil, err
	}

	return wfRun, nil
}

type preparedWorkflowTrigger struct {
	steps    []domain.WorkflowStep
	snapshot *domain.WorkflowSnapshot
}

func (e *WorkflowEngine) prepareWorkflowTrigger(
	ctx context.Context,
	wf *domain.Workflow,
	workflowID string,
	stepOverrides []domain.StepOverride,
) (preparedWorkflowTrigger, error) {
	steps, err := e.listStepsByWorkflowVersion(ctx, wf.ProjectID, workflowID, wf.Version)
	if err != nil {
		return preparedWorkflowTrigger{}, fmt.Errorf("list workflow steps by version: %w", err)
	}
	if len(stepOverrides) > 0 {
		steps, err = applyStepOverrides(steps, stepOverrides)
		if err != nil {
			return preparedWorkflowTrigger{}, fmt.Errorf("apply step overrides: %w", err)
		}
	}
	if err := ValidateDAG(steps); err != nil {
		return preparedWorkflowTrigger{}, fmt.Errorf("validate workflow dag: %w", err)
	}
	if err := e.enforceWorkflowConcurrency(ctx, wf.ProjectID, workflowID, wf.MaxConcurrentRuns); err != nil {
		return preparedWorkflowTrigger{}, err
	}

	snapshot, err := e.store.GetOrCreateWorkflowSnapshot(ctx, wf, steps)
	if err != nil {
		return preparedWorkflowTrigger{}, fmt.Errorf("create workflow snapshot: %w", err)
	}
	return preparedWorkflowTrigger{steps: steps, snapshot: snapshot}, nil
}

// workflowRunLimit is how many running runs of the workflow refuse a new one, or
// 0 for no limit. skip_if_running is a limit of one on scheduled runs.
func workflowRunLimit(wf *domain.Workflow, triggeredBy string, skipIfRunning bool) int {
	if skipIfRunning && triggeredBy == domain.TriggerCron {
		return 1
	}
	return wf.MaxConcurrentRuns
}

// enforceWorkflowConcurrency refuses a workflow that is already at its limit
// before any work is done for it. Nothing is held here: the transaction that
// creates the run counts again under a lock.
func (e *WorkflowEngine) enforceWorkflowConcurrency(ctx context.Context, projectID, workflowID string, maxConcurrentRuns int) error {
	if maxConcurrentRuns <= 0 {
		return nil
	}
	scope, err := projectScopeOf(projectID)
	if err != nil {
		return err
	}
	running, err := e.store.CountRunningWorkflowRunsScoped(ctx, scope, workflowID)
	if err != nil {
		return fmt.Errorf("count running workflow runs: %w", err)
	}
	if running >= maxConcurrentRuns {
		return domain.WorkflowRunLimitReached(workflowID, maxConcurrentRuns)
	}
	return nil
}

func (e *WorkflowEngine) createRunnableWorkflowRun(
	ctx context.Context,
	wf *domain.Workflow,
	prepared preparedWorkflowTrigger,
	workflowID string,
	projectID string,
	payload json.RawMessage,
	triggeredBy string,
	parentWorkflowRunID string,
	parentStepRunID string,
	extraTags map[string]string,
	maxRunning int,
) (*domain.WorkflowRun, []rootStepStart, error) {
	if triggeredBy == "" {
		triggeredBy = domain.TriggerManual
	}
	wfRun := newWorkflowRun(
		ctx,
		wf,
		workflowID,
		projectID,
		payload,
		triggeredBy,
		parentWorkflowRunID,
		parentStepRunID,
		prepared.snapshot,
		extraTags,
	)
	now := time.Now()
	stepRuns := initialWorkflowStepRuns(wfRun.ID, prepared.steps)
	if err := e.bootstrapWorkflowRun(ctx, wfRun, stepRuns, now, maxRunning); err != nil {
		return nil, nil, err
	}

	roots := rootWorkflowSteps(prepared.steps, stepRuns)
	wfRun.Status = domain.WfStatusRunning
	wfRun.StartedAt = &now
	e.after(ctx, func(ctx context.Context) { recordWorkflowActiveRunDelta(ctx, wfRun.ProjectID, 1) })
	telemetry.AddSentryBreadcrumb(ctx, "workflow.state", "workflow run started", map[string]any{
		"workflow_id":     wfRun.WorkflowID,
		"workflow_run_id": wfRun.ID,
		"project_id":      wfRun.ProjectID,
		"version":         wfRun.WorkflowVersion,
		"step_count":      len(stepRuns),
		"root_count":      len(roots),
	})
	return wfRun, roots, nil
}

func (e *WorkflowEngine) loadRunnableWorkflow(ctx context.Context, workflowID, projectID string) (*domain.Workflow, string, bool, error) {
	var wf *domain.Workflow
	var err error
	if projectID == "" {
		wf, err = e.store.GetWorkflow(ctx, workflowID)
	} else {
		scope, scopeErr := projectScopeOf(projectID)
		if scopeErr != nil {
			return nil, "", false, scopeErr
		}
		wf, err = e.store.GetWorkflowScoped(ctx, scope, workflowID)
	}
	if err != nil {
		return nil, "", false, fmt.Errorf("get workflow: %w", err)
	}
	if wf == nil {
		return nil, "", false, fmt.Errorf("workflow not found: %s", workflowID)
	}
	if !wf.Enabled {
		return nil, "", false, fmt.Errorf("%w: %s", domain.ErrWorkflowDisabled, workflowID)
	}

	if projectID == "" {
		projectID = wf.ProjectID
	}
	if wf.ProjectID != "" && projectID != wf.ProjectID {
		return nil, "", false, fmt.Errorf("workflow %s does not belong to project %s", workflowID, projectID)
	}
	if projectChecker, ok := e.store.(projectExecutionStateStore); ok {
		scope, err := store.NewProjectScope(projectID)
		if err != nil {
			return nil, "", false, fmt.Errorf("check workflow project execution state: %w", err)
		}
		runnable, err := projectChecker.IsProjectRunnable(ctx, scope)
		if err != nil {
			return nil, "", false, fmt.Errorf("check workflow project execution state: %w", err)
		}
		if !runnable {
			return nil, "", false, fmt.Errorf("%w: %s", ErrProjectNotRunnable, projectID)
		}
	}
	// A schedule's overlap is judged on the live definition, the one the
	// scheduler reads, not on a canary version routed to below.
	skipIfRunning := wf.SkipIfRunning
	if err := e.applyCanaryRouting(ctx, wf); err != nil {
		return nil, "", false, err
	}
	return wf, projectID, skipIfRunning, nil
}

func newWorkflowRun(
	ctx context.Context,
	wf *domain.Workflow,
	workflowID string,
	projectID string,
	payload json.RawMessage,
	triggeredBy string,
	parentWorkflowRunID string,
	parentStepRunID string,
	snapshot *domain.WorkflowSnapshot,
	extraTags map[string]string,
) *domain.WorkflowRun {
	wfRun := &domain.WorkflowRun{
		ID:                  uuid.Must(uuid.NewV7()).String(),
		WorkflowID:          workflowID,
		ProjectID:           projectID,
		Tags:                workflowRunTags(wf.Tags, extraTags),
		Status:              domain.WfStatusPending,
		TriggeredBy:         triggeredBy,
		WorkflowVersion:     wf.Version,
		WorkflowVersionID:   wf.VersionID,
		WorkflowSnapshotID:  workflowSnapshotID(snapshot),
		MaxParallelSteps:    wf.MaxParallelSteps,
		Payload:             payload,
		ParentWorkflowRunID: parentWorkflowRunID,
		ParentStepRunID:     parentStepRunID,
		TraceContext:        workflowTraceContext(ctx),
	}
	if wf.TimeoutSecs > 0 {
		expiresAt := time.Now().Add(time.Duration(wf.TimeoutSecs) * time.Second)
		wfRun.ExpiresAt = &expiresAt
	}
	return wfRun
}

func workflowRunTags(workflowTags, extraTags map[string]string) map[string]string {
	if len(workflowTags) == 0 && len(extraTags) == 0 {
		return nil
	}
	runTags := make(map[string]string, len(workflowTags)+len(extraTags))
	maps.Copy(runTags, workflowTags)
	maps.Copy(runTags, extraTags)
	return runTags
}

func workflowTraceContext(ctx context.Context) map[string]string {
	spanCtx := otelTrace.SpanContextFromContext(ctx)
	if !spanCtx.IsValid() {
		return nil
	}

	traceCtx := map[string]string{
		"traceparent": workflowTraceparent(spanCtx),
	}
	if spanCtx.TraceState().Len() > 0 {
		traceState := spanCtx.TraceState().String()
		if len(traceState) <= 512 {
			traceCtx["tracestate"] = traceState
		}
	}
	return traceCtx
}

func workflowTraceparent(spanCtx otelTrace.SpanContext) string {
	const hexChars = "0123456789abcdef"

	traceID := spanCtx.TraceID()
	spanID := spanCtx.SpanID()
	flags := byte(spanCtx.TraceFlags())

	var out [55]byte
	out[0] = '0'
	out[1] = '0'
	out[2] = '-'
	hex.Encode(out[3:35], traceID[:])
	out[35] = '-'
	hex.Encode(out[36:52], spanID[:])
	out[52] = '-'
	out[53] = hexChars[flags>>4]
	out[54] = hexChars[flags&0x0f]
	return string(out[:])
}

func workflowSnapshotID(snapshot *domain.WorkflowSnapshot) string {
	if snapshot == nil {
		return ""
	}
	return snapshot.ID
}

func initialWorkflowStepRuns(workflowRunID string, steps []domain.WorkflowStep) []domain.WorkflowStepRun {
	stepRuns := make([]domain.WorkflowStepRun, 0, len(steps))
	for i := range steps {
		step := &steps[i]
		sr := domain.WorkflowStepRun{
			ID:             uuid.Must(uuid.NewV7()).String(),
			WorkflowRunID:  workflowRunID,
			WorkflowStepID: step.ID,
			StepRef:        step.StepRef,
			DepsCompleted:  0,
			DepsRequired:   len(step.DependsOn),
		}
		if len(step.DependsOn) == 0 {
			sr.Status = domain.StepPending
			sr.DepsRequired = 0
		} else {
			sr.Status = domain.StepWaiting
		}
		stepRuns = append(stepRuns, sr)
	}
	return stepRuns
}

func (e *WorkflowEngine) bootstrapWorkflowRun(
	ctx context.Context,
	wfRun *domain.WorkflowRun,
	stepRuns []domain.WorkflowStepRun,
	now time.Time,
	maxRunning int,
) error {
	return startWorkflowRun(ctx, e.store, wfRun, stepRuns, now, maxRunning)
}

// startWorkflowRun stores a running workflow run with its step runs. Through
// bootstrapStore it takes one of the maxRunning places in the same transaction.
func startWorkflowRun(
	ctx context.Context,
	runStore EngineStore,
	wfRun *domain.WorkflowRun,
	stepRuns []domain.WorkflowStepRun,
	now time.Time,
	maxRunning int,
) error {
	if bs, ok := runStore.(bootstrapStore); ok {
		if err := bs.CreateWorkflowRunBootstrap(ctx, wfRun, stepRuns, now, maxRunning); err != nil {
			return fmt.Errorf("create workflow bootstrap: %w", err)
		}
		return nil
	}
	if err := runStore.CreateWorkflowRun(ctx, wfRun); err != nil {
		return fmt.Errorf("create workflow run: %w", err)
	}
	runScope, err := projectScopeOf(wfRun.ProjectID)
	if err != nil {
		return err
	}
	if err := runStore.UpdateWorkflowRunStatusScoped(ctx, runScope, wfRun.ID, domain.WfStatusPending, domain.WfStatusRunning, map[string]any{"started_at": now}); err != nil {
		return fmt.Errorf("start workflow run: %w", err)
	}
	for i := range stepRuns {
		if err := runStore.CreateWorkflowStepRun(ctx, &stepRuns[i]); err != nil {
			return fmt.Errorf("create step run %s: %w", stepRuns[i].StepRef, err)
		}
	}
	return nil
}

func rootWorkflowSteps(steps []domain.WorkflowStep, stepRuns []domain.WorkflowStepRun) []rootStepStart {
	roots := make([]rootStepStart, 0)
	for i := range steps {
		if len(steps[i].DependsOn) == 0 {
			roots = append(roots, rootStepStart{stepRun: &stepRuns[i], step: &steps[i]})
		}
	}
	return roots
}

// startRootWorkflowSteps starts the steps with no dependencies in one
// transition.
func (e *WorkflowEngine) startRootWorkflowSteps(
	ctx context.Context,
	wfRun *domain.WorkflowRun,
	roots []rootStepStart,
) error {
	if len(roots) == 0 {
		return nil
	}
	return e.inTransition(ctx, func(ctx context.Context, e *WorkflowEngine) error {
		locked, err := e.store.LockWorkflowRuns(ctx, []string{wfRun.ID})
		if err != nil {
			return fmt.Errorf("lock workflow run: %w", err)
		}
		if len(locked) == 0 || locked[0].Status != domain.WfStatusRunning {
			return nil
		}

		var jobs []jobStepStart
		runningStarts := 0
		runningByConcurrencyKey := make(map[string]int)
		for _, root := range roots {
			if wfRun.MaxParallelSteps > 0 && runningStarts >= wfRun.MaxParallelSteps {
				if err := e.setStepRunStatus(ctx, wfRun.ProjectID, root.stepRun.ID, domain.StepWaiting, nil); err != nil {
					return fmt.Errorf("set root step waiting %s: %w", root.step.StepRef, err)
				}
				root.stepRun.Status = domain.StepWaiting
				continue
			}
			if root.step.ConcurrencyKey != "" && runningByConcurrencyKey[root.step.ConcurrencyKey] > 0 {
				if err := e.setStepRunStatus(ctx, wfRun.ProjectID, root.stepRun.ID, domain.StepWaiting, nil); err != nil {
					return fmt.Errorf("set root step waiting by concurrency key %s: %w", root.step.StepRef, err)
				}
				root.stepRun.Status = domain.StepWaiting
				continue
			}
			running, err := e.startOrCollect(ctx, root.stepRun, root.step, wfRun, nil, &jobs)
			if err != nil {
				return fmt.Errorf("start root step %s: %w", root.step.StepRef, err)
			}
			if running {
				runningStarts++
				if root.step.ConcurrencyKey != "" {
					runningByConcurrencyKey[root.step.ConcurrencyKey]++
				}
			}
		}
		return e.startJobSteps(ctx, jobs)
	})
}

func (e *WorkflowEngine) applyCanaryRouting(ctx context.Context, wf *domain.Workflow) error {
	canaryStore, ok := e.store.(workflowCanaryStore)
	if !ok {
		return nil
	}
	scope, err := store.NewProjectScope(wf.ProjectID)
	if err != nil {
		return fmt.Errorf("load workflow canary: %w", err)
	}
	canary, err := canaryStore.GetLatestWorkflowCanary(ctx, scope, wf.ID)
	if err != nil {
		if errors.Is(err, domain.ErrCanaryNotFound) {
			return nil
		}
		return fmt.Errorf("load workflow canary: %w", err)
	}
	if canary == nil || !canary.Routes(wf.Version) {
		return nil
	}
	// A canary that routes without being active is a rolled back one.
	resolved := canary.SourceVersion
	if CanaryStatus(canary.Status) == CanaryActive {
		resolved = NewCanaryRouter().ResolveVersion(&CanaryDeployment{
			WorkflowID:    canary.WorkflowID,
			ProjectID:     canary.ProjectID,
			SourceVersion: canary.SourceVersion,
			TargetVersion: canary.TargetVersion,
			TrafficPct:    canary.TrafficPct,
			Status:        CanaryActive,
		})
	}
	if resolved == 0 || resolved == wf.Version {
		return nil
	}
	version, err := canaryStore.GetWorkflowVersionScoped(ctx, scope, wf.ID, resolved)
	if err != nil {
		return fmt.Errorf("load canary workflow version %d: %w", resolved, err)
	}
	applyWorkflowVersion(wf, version)
	return nil
}

func applyWorkflowVersion(wf *domain.Workflow, version *domain.WorkflowVersion) {
	wf.Version = version.Version
	wf.VersionID = version.VersionID
	wf.Name = version.Name
	wf.Slug = version.Slug
	wf.Description = version.Description
	wf.Enabled = version.Enabled
	wf.TimeoutSecs = version.TimeoutSecs
	wf.MaxConcurrentRuns = version.MaxConcurrentRuns
	wf.MaxParallelSteps = version.MaxParallelSteps
	wf.Cron = version.Cron
	wf.CronTimezone = version.CronTimezone
	wf.SkipIfRunning = version.SkipIfRunning
}
