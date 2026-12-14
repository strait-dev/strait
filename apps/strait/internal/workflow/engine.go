package workflow

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"time"

	"github.com/google/uuid"
	"github.com/samber/lo"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	otelTrace "go.opentelemetry.io/otel/trace"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/telemetry"
)

// DefaultMaxNestingDepth is the nesting limit when none is specified on the step.
const DefaultMaxNestingDepth = 10

// maxTraceStateLen is the longest tracestate kept with a pipeline run.
const maxTraceStateLen = 512

type WorkflowEngine struct {
	// transition and unbound are set on the copy that writes inside a transition.
	transition

	store           EngineStore
	queue           EngineQueue
	logger          *slog.Logger
	maxNestingDepth int
	metrics         *telemetry.Metrics
	stepsCache      *DefinitionCache
	// callback is the step callback built on this engine, which progression copies.
	callback *StepCallback
	unbound  *WorkflowEngine
}

// EngineStore is what starting a pipeline run and its steps needs. Every method
// is required: a store that lacked one would skip a limit or split a write. The
// engine starts the first steps of a run the way the callback starts later ones.
type EngineStore interface {
	CallbackStore
	// CreateWorkflowRunBootstrap stores a running pipeline run with its step runs
	// and takes one of the maxRunning places, all in one transaction.
	CreateWorkflowRunBootstrap(ctx context.Context, run *domain.WorkflowRun, stepRuns []domain.WorkflowStepRun, startedAt time.Time, maxRunning int) error
	// MarkApprovalStepWaiting makes a step wait and creates the approval it waits
	// for as one write, so a person can always decide a run that waits.
	MarkApprovalStepWaiting(ctx context.Context, stepRunID string, startedAt time.Time, approval *domain.WorkflowStepApproval) error
	IsProjectRunnable(ctx context.Context, scope store.ProjectScope) (bool, error)
	GetLatestWorkflowCanary(ctx context.Context, scope store.ProjectScope, workflowID string) (*domain.CanaryDeployment, error)
	GetWorkflowVersionScoped(ctx context.Context, scope store.ProjectScope, workflowID string, version int) (*domain.WorkflowVersion, error)
	GetWorkflowPolicyByProjectScoped(ctx context.Context, scope store.ProjectScope) (*domain.WorkflowPolicy, error)
	// GetWorkflow reads a workflow for a trigger that names no project.
	GetWorkflow(ctx context.Context, id string) (*domain.Workflow, error)
	CountRunningWorkflowRunsScoped(ctx context.Context, scope store.ProjectScope, workflowID string) (int, error)
	CreateEventTrigger(ctx context.Context, trigger *domain.EventTrigger) error
	GetOrCreateWorkflowSnapshot(ctx context.Context, wf *domain.Workflow, steps []domain.WorkflowStep) (*domain.WorkflowSnapshot, error)
	CopyRunState(ctx context.Context, fromRunID, toRunID string) error
	GetJobCostEstimateScoped(ctx context.Context, scope store.ProjectScope, jobID string) (*domain.JobCostEstimate, error)
	ListEnabledNotificationChannelsScoped(ctx context.Context, scope store.ProjectScope) ([]domain.NotificationChannel, error)
	CreateNotificationDelivery(ctx context.Context, d *domain.NotificationDelivery) error
	StartStepRuns(ctx context.Context, stepRunIDs, jobRunIDs []string, startedAt time.Time) error
}

type EngineQueue interface {
	Enqueue(ctx context.Context, run *domain.JobRun) error
	// RequeuePausedJobRuns queues the paused job runs of a pipeline run again and
	// publishes them as ready, which only the queue can do.
	RequeuePausedJobRuns(ctx context.Context, workflowRunID string) (int64, error)
}

// ErrProjectNotRunnable refuses a workflow run in a project that does not exist,
// was deleted or is suspended.
var ErrProjectNotRunnable = errors.New("project is not active for workflow execution")

// NewWorkflowEngine creates a new workflow engine for triggering and managing workflow runs.
func NewWorkflowEngine(engineStore EngineStore, queue EngineQueue, logger *slog.Logger) *WorkflowEngine {
	if logger == nil {
		logger = slog.Default()
	}

	e := &WorkflowEngine{
		store:           engineStore,
		queue:           queue,
		logger:          logger,
		maxNestingDepth: DefaultMaxNestingDepth,
	}
	// Until a step callback is built on the engine, it has one of its own.
	NewStepCallback(engineStore, e, logger)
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
		attribute.String("trigger_type", trigger.TriggerType),
	))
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
		keyWorkflowID:            workflowID,
		keyProjectID:             projectID,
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
		triggerStatus = outcomeError
		return nil, err
	}

	prepared, err := e.prepareWorkflowTrigger(ctx, wf, workflowID, stepOverrides)
	if err != nil {
		triggerStatus = outcomeError
		return nil, err
	}

	wfRun, stepRuns, err := e.createRunnableWorkflowRun(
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
		triggerStatus = outcomeError
		return nil, err
	}

	if err := e.startFirstSteps(ctx, wfRun, prepared.steps, stepRuns); err != nil {
		triggerStatus = outcomeError
		return nil, err
	}

	return wfRun, nil
}

type preparedWorkflowTrigger struct {
	steps    []domain.WorkflowStep
	snapshot *domain.WorkflowSnapshot
}

// checkWorkflowPolicy applies the project's current policy to the effective
// steps of a trigger, after canary routing and trigger-time overrides.
func (e *WorkflowEngine) checkWorkflowPolicy(ctx context.Context, projectID string, steps []domain.WorkflowStep) error {
	scope, err := projectScopeOf(projectID)
	if err != nil {
		return fmt.Errorf("load workflow policy: %w", err)
	}
	policy, err := e.store.GetWorkflowPolicyByProjectScoped(ctx, scope)
	if err != nil {
		return fmt.Errorf("load workflow policy: %w", err)
	}
	if err := policy.CheckSteps(steps); err != nil {
		return fmt.Errorf("workflow policy: %w", err)
	}
	return nil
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
		steps, err = ApplyStepOverrides(steps, stepOverrides)
		if err != nil {
			return preparedWorkflowTrigger{}, fmt.Errorf("apply step overrides: %w", err)
		}
	}
	if err := ValidateDAG(steps); err != nil {
		return preparedWorkflowTrigger{}, fmt.Errorf("validate workflow dag: %w", err)
	}
	if err := e.checkWorkflowPolicy(ctx, wf.ProjectID, steps); err != nil {
		return preparedWorkflowTrigger{}, err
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
) (*domain.WorkflowRun, []domain.WorkflowStepRun, error) {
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

	wfRun.Status = domain.WfStatusRunning
	wfRun.StartedAt = &now
	e.after(ctx, func(ctx context.Context) { recordWorkflowActiveRunDelta(ctx, 1) })
	telemetry.AddSentryBreadcrumb(ctx, "workflow.state", "workflow run started", map[string]any{
		keyWorkflowID:    wfRun.WorkflowID,
		keyWorkflowRunID: wfRun.ID,
		keyProjectID:     wfRun.ProjectID,
		"version":        wfRun.WorkflowVersion,
		"step_count":     len(stepRuns),
		"root_count":     lo.CountBy(prepared.steps, func(step domain.WorkflowStep) bool { return len(step.DependsOn) == 0 }),
	})
	return wfRun, stepRuns, nil
}

func (e *WorkflowEngine) loadRunnableWorkflow(ctx context.Context, workflowID, projectID string) (loaded *domain.Workflow, runProjectID string, overlapSkips bool, loadErr error) {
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
	if err := e.requireRunnableProject(ctx, projectID); err != nil {
		return nil, "", false, err
	}
	// A schedule's overlap is judged on the live definition, the one the
	// scheduler reads, not on a canary version routed to below.
	skipIfRunning := wf.SkipIfRunning
	if err := e.applyCanaryRouting(ctx, wf); err != nil {
		return nil, "", false, err
	}
	return wf, projectID, skipIfRunning, nil
}

// requireRunnableProject refuses with ErrProjectNotRunnable a project no new
// workflow run may start in.
func (e *WorkflowEngine) requireRunnableProject(ctx context.Context, projectID string) error {
	scope, err := store.NewProjectScope(projectID)
	if err != nil {
		return fmt.Errorf("check workflow project execution state: %w", err)
	}
	runnable, err := e.store.IsProjectRunnable(ctx, scope)
	if err != nil {
		return fmt.Errorf("check workflow project execution state: %w", err)
	}
	if !runnable {
		return fmt.Errorf("%w: %s", ErrProjectNotRunnable, projectID)
	}
	return nil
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
		if len(traceState) <= maxTraceStateLen {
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

// startWorkflowRun stores a running workflow run with its step runs, taking one
// of the maxRunning places.
func startWorkflowRun(
	ctx context.Context,
	runStore EngineStore,
	wfRun *domain.WorkflowRun,
	stepRuns []domain.WorkflowStepRun,
	now time.Time,
	maxRunning int,
) error {
	if err := runStore.CreateWorkflowRunBootstrap(ctx, wfRun, stepRuns, now, maxRunning); err != nil {
		return fmt.Errorf("create workflow bootstrap: %w", err)
	}
	return nil
}

// startFirstSteps starts the ready steps of a run that was just stored, in one
// transition, under the limits and conditions every later step is held to.
func (e *WorkflowEngine) startFirstSteps(
	ctx context.Context,
	wfRun *domain.WorkflowRun,
	steps []domain.WorkflowStep,
	stepRuns []domain.WorkflowStepRun,
) error {
	return e.inTransition(ctx, func(ctx context.Context, e *WorkflowEngine) error {
		locked, err := e.store.LockWorkflowRuns(ctx, []string{wfRun.ID})
		if err != nil {
			return fmt.Errorf("lock workflow run: %w", err)
		}
		if len(locked) == 0 || locked[0].Status != domain.WfStatusRunning {
			return nil
		}

		ready := readySteps{
			candidates:    slices.Clone(stepRuns),
			statuses:      make(map[string]domain.StepRunStatus, len(stepRuns)),
			outputs:       make(map[string]json.RawMessage),
			holdAsWaiting: true,
		}
		sortStepRuns(ready.candidates)
		for i := range stepRuns {
			sr := &stepRuns[i]
			ready.statuses[sr.StepRef] = sr.Status
			if sr.Status == domain.StepCompleted {
				ready.outputs[sr.StepRef] = sr.Output
			}
		}
		d := newDefinition(steps)
		wc := &wfCtx{run: wfRun, steps: d.steps, stepByRef: d.stepByRef, stepIndex: d.stepIndex, dependents: d.dependents}
		// A retry of a run whose steps all completed has no step to start, so no
		// step end would ever close it.
		if !slices.ContainsFunc(stepRuns, func(sr domain.WorkflowStepRun) bool { return !sr.Status.IsTerminal() }) {
			if err := e.progression().checkWorkflowCompletion(ctx, wfRun.ID, wc); err != nil {
				return err
			}
			wfRun.Status, wfRun.FinishedAt = wc.run.Status, wc.run.FinishedAt
			return nil
		}
		return e.progression().startAndFinish(ctx, wc, ready)
	})
}

func (e *WorkflowEngine) applyCanaryRouting(ctx context.Context, wf *domain.Workflow) error {
	scope, err := store.NewProjectScope(wf.ProjectID)
	if err != nil {
		return fmt.Errorf("load workflow canary: %w", err)
	}
	canary, err := e.store.GetLatestWorkflowCanary(ctx, scope, wf.ID)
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
		resolved = NewCanaryRouter().ResolveVersion(canary)
	}
	if resolved == 0 || resolved == wf.Version {
		return nil
	}
	version, err := e.store.GetWorkflowVersionScoped(ctx, scope, wf.ID, resolved)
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
