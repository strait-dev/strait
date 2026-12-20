package pipelines

import (
	"bytes"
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

	"strait/internal/crashpoint"
	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/telemetry"
)

// DefaultMaxNestingDepth is the nesting limit when none is specified on the step.
const DefaultMaxNestingDepth = 10

// maxTraceStateLen is the longest tracestate kept with a pipeline run.
const maxTraceStateLen = 512

type PipelineEngine struct {
	// transition and unbound are set on the copy that writes inside a transition.
	transition

	store           EngineStore
	queue           EngineQueue
	logger          *slog.Logger
	maxNestingDepth int
	metrics         *telemetry.Metrics
	stepsCache      *DefinitionCache
	// callback is the step callback built on this engine, which progression copies.
	callback  *StepCallback
	approvals stepApprovals
	// keeper holds the large values, nil without object storage.
	keeper  *valueKeeper
	unbound *PipelineEngine
}

// EngineStore is what starting a pipeline run and its steps needs. Every method
// is required: a store that lacked one would skip a limit or split a write. The
// engine starts the first steps of a run the way the callback starts later ones.
type EngineStore interface {
	CallbackStore
	// CreatePipelineRunBootstrap stores a running pipeline run with its step runs
	// and takes one of the maxRunning places, all in one transaction.
	CreatePipelineRunBootstrap(ctx context.Context, run *domain.PipelineRun, stepRuns []domain.PipelineStepRun, startedAt time.Time, maxRunning int) error
	CheckPipelineStart(ctx context.Context, scope store.ProjectScope, pipelineID string, version int) (store.PipelineStart, error)
	GetLatestPipelineCanary(ctx context.Context, scope store.ProjectScope, pipelineID string) (*domain.CanaryDeployment, error)
	GetPipelineVersionScoped(ctx context.Context, scope store.ProjectScope, pipelineID string, version int) (*domain.PipelineVersion, error)
	GetPipelinePolicyByProjectScoped(ctx context.Context, scope store.ProjectScope) (*domain.PipelinePolicy, error)
	// GetPipeline reads a pipeline for a trigger that names no project.
	GetPipeline(ctx context.Context, id string) (*domain.Pipeline, error)
	CountRunningPipelineRunsScoped(ctx context.Context, scope store.ProjectScope, pipelineID string) (int, error)
	CreateEventTrigger(ctx context.Context, trigger *domain.EventTrigger) error
	CopyRunState(ctx context.Context, fromRunID, toRunID string) error
	GetJobCostEstimateScoped(ctx context.Context, scope store.ProjectScope, jobID string) (*domain.JobCostEstimate, error)
	StartStepRuns(ctx context.Context, stepRunIDs, jobRunIDs []string, startedAt time.Time) error
}

type EngineQueue interface {
	Enqueue(ctx context.Context, run *domain.JobRun) error
	// RequeuePausedJobRuns queues the paused job runs of a pipeline run again and
	// publishes them as ready, which only the queue can do.
	RequeuePausedJobRuns(ctx context.Context, pipelineRunID string) (int64, error)
}

// ErrProjectNotRunnable refuses a pipeline run in a project that does not exist,
// was deleted or is suspended.
var ErrProjectNotRunnable = errors.New("project is not active for pipeline execution")

// errProjectSuspended is ErrProjectNotRunnable for a project that may become active again.
var errProjectSuspended = fmt.Errorf("%w: it is suspended", ErrProjectNotRunnable)

// NewPipelineEngine creates a new pipeline engine for triggering and managing pipeline runs.
func NewPipelineEngine(engineStore EngineStore, queue EngineQueue, logger *slog.Logger) *PipelineEngine {
	if logger == nil {
		logger = slog.Default()
	}

	e := &PipelineEngine{
		store:           engineStore,
		queue:           queue,
		logger:          logger,
		maxNestingDepth: DefaultMaxNestingDepth,
		approvals:       builtInApprovals(),
	}
	// Until a step callback is built on the engine, it has one of its own.
	NewStepCallback(engineStore, e, logger)
	return e
}

func (e *PipelineEngine) WithMetrics(m *telemetry.Metrics) *PipelineEngine {
	e.metrics = m
	return e
}

// WithDefinitionCache makes the engine read pipeline versions through cache.
func (e *PipelineEngine) WithDefinitionCache(cache *DefinitionCache) *PipelineEngine {
	e.stepsCache = cache
	return e
}

// WithMaxNestingDepth overrides the default sub-pipeline nesting depth limit.
func (e *PipelineEngine) WithMaxNestingDepth(n int) *PipelineEngine {
	if n > 0 {
		e.maxNestingDepth = n
	}
	return e
}

func (e *PipelineEngine) TriggerPipeline(
	ctx context.Context,
	pipelineID, projectID string,
	payload json.RawMessage,
	triggeredBy string,
	stepOverrides []domain.StepOverride,
	extraTags map[string]string,
) (*domain.PipelineRun, error) {
	return e.triggerPipelineInternal(ctx, nil, pipelineID, projectID, payload, triggeredBy, "", "", stepOverrides, extraTags, nil, nil)
}

// TriggerLoadedPipeline is TriggerPipeline for a caller that has read the pipeline in the project it
// names, so the engine does not read it again. The caller's read is the one the engine would make: a
// project that is not the pipeline's is refused as a pipeline that is not found, and the pipeline is
// not changed.
func (e *PipelineEngine) TriggerLoadedPipeline(
	ctx context.Context,
	wf *domain.Pipeline,
	projectID string,
	payload json.RawMessage,
	triggeredBy string,
	stepOverrides []domain.StepOverride,
	extraTags map[string]string,
) (*domain.PipelineRun, error) {
	return e.TriggerAskedPipeline(ctx, wf, projectID, payload, triggeredBy, stepOverrides, extraTags, nil)
}

// TriggerAskedPipeline is TriggerLoadedPipeline for a run somebody asked for: asked is who, from events.Asked.
func (e *PipelineEngine) TriggerAskedPipeline(
	ctx context.Context,
	wf *domain.Pipeline,
	projectID string,
	payload json.RawMessage,
	triggeredBy string,
	stepOverrides []domain.StepOverride,
	extraTags map[string]string,
	asked json.RawMessage,
) (*domain.PipelineRun, error) {
	if wf == nil {
		return nil, errors.New("trigger loaded pipeline: pipeline is nil")
	}
	return e.triggerPipelineInternal(ctx, wf, wf.ID, projectID, payload, triggeredBy, "", "", stepOverrides, extraTags, nil, asked)
}

// TriggerSubPipeline triggers a pipeline as a child of another pipeline run.
func (e *PipelineEngine) TriggerSubPipeline(
	ctx context.Context,
	pipelineID, projectID string,
	payload json.RawMessage,
	triggeredBy string,
	parentPipelineRunID string,
	parentStepRunID string,
) (*domain.PipelineRun, error) {
	return e.triggerPipelineInternal(ctx, nil, pipelineID, projectID, payload, triggeredBy, parentPipelineRunID, parentStepRunID, nil, nil, nil, nil)
}

func (e *PipelineEngine) recordTrigger(ctx context.Context, status string) {
	if e.metrics == nil {
		return
	}
	e.metrics.PipelineTriggers.Add(ctx, 1, metric.WithAttributes(attribute.String("status", status)))
}

func (e *PipelineEngine) recordEventTriggerCreated(ctx context.Context, trigger *domain.EventTrigger) {
	if e.metrics == nil {
		return
	}
	e.metrics.EventTriggersCreated.Add(ctx, 1, metric.WithAttributes(
		attribute.String("source_type", trigger.SourceType),
		attribute.String("trigger_type", trigger.TriggerType),
	))
}

// listStepsByPipelineVersion reads the steps of a version of a pipeline of the project. The cache is
// keyed by the pipeline, which belongs to one project, so a project that is not the pipeline's loads
// nothing into it.
func (e *PipelineEngine) listStepsByPipelineVersion(ctx context.Context, projectID, pipelineID string, version int) ([]domain.PipelineStep, error) {
	key := pipelineStepsVersionKey{PipelineID: pipelineID, Version: version}
	loader := func(loadCtx context.Context, loadKey pipelineStepsVersionKey) ([]domain.PipelineStep, error) {
		scope, err := projectScopeOf(projectID)
		if err != nil {
			return nil, err
		}
		steps, err := e.store.ListStepsByPipelineVersionScoped(loadCtx, scope, loadKey.PipelineID, loadKey.Version)
		if err != nil {
			return nil, err
		}
		return domain.ClonePipelineSteps(steps), nil
	}
	if e.stepsCache == nil {
		return loader(ctx, key)
	}
	return e.stepsCache.load(ctx, key, loader)
}

// triggerPipelineInternal creates a run and starts its first steps. stored, when set, runs between the two,
// in their transaction. A refusal comes before anything is written.
func (e *PipelineEngine) triggerPipelineInternal(
	ctx context.Context,
	loaded *domain.Pipeline,
	pipelineID, projectID string,
	payload json.RawMessage,
	triggeredBy string,
	parentPipelineRunID string,
	parentStepRunID string,
	stepOverrides []domain.StepOverride,
	extraTags map[string]string,
	stored func(context.Context, *PipelineEngine) error,
	asked json.RawMessage,
) (*domain.PipelineRun, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "pipeline.TriggerPipeline")
	defer span.End()
	telemetry.AddSentryBreadcrumb(ctx, "pipeline.state", "pipeline trigger requested", map[string]any{
		keyPipelineID:            pipelineID,
		keyProjectID:             projectID,
		"triggered_by":           triggeredBy,
		"parent_pipeline_run_id": parentPipelineRunID,
		"parent_step_run_id":     parentStepRunID,
	})
	triggerStatus := outcomeSuccess
	defer func() {
		e.recordTrigger(ctx, triggerStatus)
	}()

	wf, projectID, overlap, err := e.loadRunnablePipeline(ctx, loaded, pipelineID, projectID)
	if err != nil {
		triggerStatus = outcomeError
		return nil, err
	}

	maxRunning := pipelineRunLimit(wf, triggeredBy, overlap)
	prepared, err := e.preparePipelineTrigger(ctx, wf, pipelineID, stepOverrides, maxRunning)
	if err != nil {
		triggerStatus = outcomeError
		return nil, err
	}

	prepared.asked = asked
	wfRun, err := e.startNewRun(ctx, prepared.steps, func(ctx context.Context, e *PipelineEngine) (*domain.PipelineRun, []domain.PipelineStepRun, error) {
		return e.createRunnablePipelineRun(
			ctx,
			wf,
			prepared,
			pipelineID,
			projectID,
			payload,
			triggeredBy,
			parentPipelineRunID,
			parentStepRunID,
			extraTags,
			maxRunning,
		)
	}, stored)
	if err != nil {
		triggerStatus = outcomeError
		return nil, err
	}

	return wfRun, nil
}

type preparedPipelineTrigger struct {
	steps     []domain.PipelineStep
	overrides []domain.StepOverride
	// asked is who asked for the run (events.Asked).
	asked json.RawMessage
}

// checkPipelinePolicy applies the project's current policy to the effective
// steps of a trigger, after canary routing and trigger-time overrides.
func (e *PipelineEngine) checkPipelinePolicy(ctx context.Context, projectID string, steps []domain.PipelineStep) error {
	scope, err := projectScopeOf(projectID)
	if err != nil {
		return fmt.Errorf("load pipeline policy: %w", err)
	}
	policy, err := e.store.GetPipelinePolicyByProjectScoped(ctx, scope)
	if err != nil {
		return fmt.Errorf("load pipeline policy: %w", err)
	}
	if err := policy.CheckSteps(steps); err != nil {
		return unstartable(fmt.Errorf("pipeline policy: %w", err))
	}
	return nil
}

func (e *PipelineEngine) preparePipelineTrigger(
	ctx context.Context,
	wf *domain.Pipeline,
	pipelineID string,
	stepOverrides []domain.StepOverride,
	maxRunning int,
) (preparedPipelineTrigger, error) {
	steps, err := e.listStepsByPipelineVersion(ctx, wf.ProjectID, pipelineID, wf.Version)
	if err != nil {
		return preparedPipelineTrigger{}, fmt.Errorf("list pipeline steps by version: %w", err)
	}
	if len(stepOverrides) > 0 {
		steps, err = ApplyNewRunOverrides(steps, stepOverrides)
		if err != nil {
			return preparedPipelineTrigger{}, fmt.Errorf("apply step overrides: %w", err)
		}
	}
	if err := ValidateDAG(steps); err != nil {
		return preparedPipelineTrigger{}, unstartable(fmt.Errorf("validate pipeline dag: %w", err))
	}
	if err := e.checkPipelinePolicy(ctx, wf.ProjectID, steps); err != nil {
		return preparedPipelineTrigger{}, err
	}
	if err := e.enforcePipelineConcurrency(ctx, wf.ProjectID, pipelineID, maxRunning); err != nil {
		return preparedPipelineTrigger{}, err
	}
	return preparedPipelineTrigger{steps: steps, overrides: stepOverrides}, nil
}

// pipelineRunLimit is how many running runs of the pipeline refuse a new one, or
// 0 for no limit. The overlap policy decides it for a scheduled run: skip is a
// limit of one, and cancel_running needs no place, since the scheduler cancels
// the runs that hold them once the new one is there.
func pipelineRunLimit(wf *domain.Pipeline, triggeredBy string, overlap domain.CronOverlapPolicy) int {
	if triggeredBy == domain.TriggerCron {
		switch overlap {
		case domain.OverlapPolicySkip:
			return 1
		case domain.OverlapPolicyCancelRunning:
			return 0
		case domain.OverlapPolicyAllow:
		}
	}
	return wf.MaxConcurrentRuns
}

// enforcePipelineConcurrency refuses a pipeline that is already at its limit
// before any work is done for it. Nothing is held here: the transaction that
// creates the run counts again under a lock.
func (e *PipelineEngine) enforcePipelineConcurrency(ctx context.Context, projectID, pipelineID string, maxConcurrentRuns int) error {
	if maxConcurrentRuns <= 0 {
		return nil
	}
	scope, err := projectScopeOf(projectID)
	if err != nil {
		return err
	}
	running, err := e.store.CountRunningPipelineRunsScoped(ctx, scope, pipelineID)
	if err != nil {
		return fmt.Errorf("count running pipeline runs: %w", err)
	}
	if running >= maxConcurrentRuns {
		return domain.PipelineRunLimitReached(pipelineID, maxConcurrentRuns)
	}
	return nil
}

func (e *PipelineEngine) createRunnablePipelineRun(
	ctx context.Context,
	wf *domain.Pipeline,
	prepared preparedPipelineTrigger,
	pipelineID string,
	projectID string,
	payload json.RawMessage,
	triggeredBy string,
	parentPipelineRunID string,
	parentStepRunID string,
	extraTags map[string]string,
	maxRunning int,
) (*domain.PipelineRun, []domain.PipelineStepRun, error) {
	if triggeredBy == "" {
		triggeredBy = domain.TriggerManual
	}
	wfRun := newPipelineRun(
		ctx,
		wf,
		pipelineID,
		projectID,
		payload,
		triggeredBy,
		parentPipelineRunID,
		parentStepRunID,
		prepared.overrides,
		extraTags,
	)
	wfRun.Asked = prepared.asked
	now := time.Now()
	stepRuns := initialPipelineStepRuns(wfRun.ID, prepared.steps)
	if err := e.bootstrapPipelineRun(ctx, wfRun, stepRuns, now, maxRunning); err != nil {
		return nil, nil, err
	}

	e.after(ctx, func(ctx context.Context) { recordPipelineActiveRunDelta(ctx, 1) })
	telemetry.AddSentryBreadcrumb(ctx, "pipeline.state", "pipeline run started", map[string]any{
		keyPipelineID:    wfRun.PipelineID,
		keyPipelineRunID: wfRun.ID,
		keyProjectID:     wfRun.ProjectID,
		"version":        wfRun.PipelineVersion,
		"step_count":     len(stepRuns),
		"root_count":     lo.CountBy(prepared.steps, func(step domain.PipelineStep) bool { return len(step.DependsOn) == 0 }),
	})
	return wfRun, stepRuns, nil
}

// readPipeline is the pipeline a trigger starts: the one its caller read, as a copy, or the one the store
// reads in the project, or by id when no project is named.
func (e *PipelineEngine) readPipeline(ctx context.Context, loaded *domain.Pipeline, pipelineID, projectID string) (*domain.Pipeline, error) {
	switch {
	case loaded != nil:
		if projectID != "" && projectID != loaded.ProjectID {
			return nil, store.ErrPipelineNotFound
		}
		// The engine routes the copy to a canary version, and the caller keeps the pipeline it read.
		copied := *loaded
		return &copied, nil
	case projectID == "":
		return e.store.GetPipeline(ctx, pipelineID)
	default:
		scope, err := projectScopeOf(projectID)
		if err != nil {
			return nil, err
		}
		return e.store.GetPipelineScoped(ctx, scope, pipelineID)
	}
}

func (e *PipelineEngine) loadRunnablePipeline(ctx context.Context, loaded *domain.Pipeline, pipelineID, projectID string) (runnable *domain.Pipeline, runProjectID string, overlap domain.CronOverlapPolicy, loadErr error) {
	wf, err := e.readPipeline(ctx, loaded, pipelineID, projectID)
	if err != nil {
		err = fmt.Errorf("get pipeline: %w", err)
		if errors.Is(err, store.ErrPipelineNotFound) {
			err = unstartable(err)
		}
		return nil, "", "", err
	}
	if wf == nil {
		return nil, "", "", unstartable(fmt.Errorf("pipeline not found: %s", pipelineID))
	}
	if !wf.Enabled {
		return nil, "", "", unstartable(fmt.Errorf("%w: %s", domain.ErrPipelineDisabled, pipelineID))
	}

	if projectID == "" {
		projectID = wf.ProjectID
	}
	if wf.ProjectID != "" && projectID != wf.ProjectID {
		return nil, "", "", unstartable(fmt.Errorf("pipeline %s does not belong to project %s", pipelineID, projectID))
	}
	// A schedule's overlap is judged on the live definition, the one the
	// scheduler reads, not on a canary version routed to below.
	overlap = wf.CronOverlapPolicy
	if err := e.applyCanaryRouting(ctx, wf); err != nil {
		return nil, "", "", err
	}
	if err := e.checkStart(ctx, projectID, wf.ID, wf.Version); err != nil {
		return nil, "", "", err
	}
	return wf, projectID, overlap, nil
}

// checkStart refuses a new run of the version in a project no new pipeline run may start in, with
// ErrProjectNotRunnable, and one that has a job in an archived environment, with ErrEnvironmentArchived.
func (e *PipelineEngine) checkStart(ctx context.Context, projectID, pipelineID string, version int) error {
	scope, err := store.NewProjectScope(projectID)
	if err != nil {
		return fmt.Errorf("check pipeline start: %w", err)
	}
	start, err := e.store.CheckPipelineStart(ctx, scope, pipelineID, version)
	switch {
	case err != nil:
		return fmt.Errorf("check pipeline start: %w", err)
	case !start.ProjectExists:
		return fmt.Errorf("%w: %s", ErrProjectNotRunnable, projectID)
	case start.ProjectSuspended:
		return fmt.Errorf("%w: %s", errProjectSuspended, projectID)
	case start.EnvironmentArchived:
		return unstartable(fmt.Errorf("%w: pipeline %s runs a job in it", domain.ErrEnvironmentArchived, pipelineID))
	}
	return nil
}

// oneValuePerKey returns payload with the last value of each key that it gives twice, which is what the
// database keeps. The first steps of a run read the payload of the trigger and the later ones the stored
// one, so without this an event key could differ between them. Any other payload stays as it is.
func oneValuePerKey(payload json.RawMessage) json.RawMessage {
	if len(payload) == 0 || payload.IsValid() {
		return payload
	}
	decoder := json.NewDecoder(bytes.NewReader(payload))
	// A number keeps its digits.
	decoder.UseNumber()
	var value any
	if err := decoder.Decode(&value); err != nil {
		return payload
	}
	canonical, err := json.Marshal(value)
	if err != nil {
		return payload
	}
	return canonical
}

func newPipelineRun(
	ctx context.Context,
	wf *domain.Pipeline,
	pipelineID string,
	projectID string,
	payload json.RawMessage,
	triggeredBy string,
	parentPipelineRunID string,
	parentStepRunID string,
	stepOverrides []domain.StepOverride,
	extraTags map[string]string,
) *domain.PipelineRun {
	wfRun := &domain.PipelineRun{
		ID:                  uuid.Must(uuid.NewV7()).String(),
		PipelineID:          pipelineID,
		ProjectID:           projectID,
		Tags:                pipelineRunTags(wf.Tags, extraTags),
		Status:              domain.WfStatusRunning,
		TriggeredBy:         triggeredBy,
		PipelineVersion:     wf.Version,
		PipelineVersionID:   wf.VersionID,
		StepOverrides:       stepOverrides,
		MaxParallelSteps:    wf.MaxParallelSteps,
		Payload:             oneValuePerKey(payload),
		ParentPipelineRunID: parentPipelineRunID,
		ParentStepRunID:     parentStepRunID,
		TraceContext:        pipelineTraceContext(ctx),
	}
	if wf.TimeoutSecs > 0 {
		expiresAt := time.Now().Add(time.Duration(wf.TimeoutSecs) * time.Second)
		wfRun.ExpiresAt = &expiresAt
	}
	return wfRun
}

func pipelineRunTags(pipelineTags, extraTags map[string]string) map[string]string {
	if len(pipelineTags) == 0 && len(extraTags) == 0 {
		return nil
	}
	runTags := make(map[string]string, len(pipelineTags)+len(extraTags))
	maps.Copy(runTags, pipelineTags)
	maps.Copy(runTags, extraTags)
	return runTags
}

func pipelineTraceContext(ctx context.Context) map[string]string {
	spanCtx := otelTrace.SpanContextFromContext(ctx)
	if !spanCtx.IsValid() {
		return nil
	}

	traceCtx := map[string]string{
		"traceparent": pipelineTraceparent(spanCtx),
	}
	if spanCtx.TraceState().Len() > 0 {
		traceState := spanCtx.TraceState().String()
		if len(traceState) <= maxTraceStateLen {
			traceCtx["tracestate"] = traceState
		}
	}
	return traceCtx
}

func pipelineTraceparent(spanCtx otelTrace.SpanContext) string {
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

func initialPipelineStepRuns(pipelineRunID string, steps []domain.PipelineStep) []domain.PipelineStepRun {
	stepRuns := make([]domain.PipelineStepRun, 0, len(steps))
	for i := range steps {
		step := &steps[i]
		sr := domain.PipelineStepRun{
			ID:             uuid.Must(uuid.NewV7()).String(),
			PipelineRunID:  pipelineRunID,
			PipelineStepID: step.ID,
			StepRef:        step.StepRef,
			DepsCompleted:  0,
			// The end of a step counts once for a dependent that names it twice.
			DepsRequired: len(lo.Uniq(step.DependsOn)),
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

func (e *PipelineEngine) bootstrapPipelineRun(
	ctx context.Context,
	wfRun *domain.PipelineRun,
	stepRuns []domain.PipelineStepRun,
	now time.Time,
	maxRunning int,
) error {
	return startPipelineRun(ctx, e.store, wfRun, stepRuns, now, maxRunning)
}

// startPipelineRun stores a running pipeline run with its step runs, taking one
// of the maxRunning places.
func startPipelineRun(
	ctx context.Context,
	runStore EngineStore,
	wfRun *domain.PipelineRun,
	stepRuns []domain.PipelineStepRun,
	now time.Time,
	maxRunning int,
) error {
	if err := runStore.CreatePipelineRunBootstrap(ctx, wfRun, stepRuns, now, maxRunning); err != nil {
		return fmt.Errorf("create pipeline bootstrap: %w", err)
	}
	return nil
}

// startNewRun stores the run that create returns and starts its first steps in one transaction: a
// trigger that fails leaves nothing behind, so its caller can make it again. stored, when set, runs between
// the two.
func (e *PipelineEngine) startNewRun(
	ctx context.Context,
	steps []domain.PipelineStep,
	create func(context.Context, *PipelineEngine) (*domain.PipelineRun, []domain.PipelineStepRun, error),
	stored func(context.Context, *PipelineEngine) error,
) (*domain.PipelineRun, error) {
	var started *domain.PipelineRun
	err := e.inTransition(ctx, func(ctx context.Context, e *PipelineEngine) error {
		run, stepRuns, err := create(ctx, e)
		if err != nil {
			return err
		}
		if stored != nil {
			if err := stored(ctx, e); err != nil {
				return err
			}
		}
		crashpoint.Hit(crashpoint.PipelineRunCreated)
		started = run
		return e.startFirstSteps(ctx, run, steps, stepRuns)
	})
	if err != nil {
		return nil, err
	}
	return started, nil
}

// startFirstSteps starts the ready steps of a run that the current transition
// stored. Nobody else sees the run before the commit, so it takes no lock.
func (e *PipelineEngine) startFirstSteps(
	ctx context.Context,
	wfRun *domain.PipelineRun,
	steps []domain.PipelineStep,
	stepRuns []domain.PipelineStepRun,
) error {
	ready := readySteps{
		candidates:    slices.Clone(stepRuns),
		statuses:      make(map[string]domain.StepRunStatus, len(stepRuns)),
		outputs:       make(map[string]store.StepOutput),
		holdAsWaiting: true,
	}
	sortStepRuns(ready.candidates)
	for i := range stepRuns {
		sr := &stepRuns[i]
		ready.statuses[sr.StepRef] = sr.Status
		if sr.Status == domain.StepCompleted {
			ready.outputs[sr.StepRef] = store.StepOutput{StepRunID: sr.ID, Inline: sr.Output, Ref: sr.OutputRef}
			if sr.OutputRef != nil && sr.OutputFrom != "" {
				e.values.readThrough(sr.ID, store.StepValueOwner(wfRun.ProjectID, sr.OutputFrom))
			}
		}
	}
	d := newDefinition(steps)
	wc := &wfCtx{run: wfRun, steps: d.steps, stepByRef: d.stepByRef, stepIndex: d.stepIndex, dependents: d.dependents}
	// A retry of a run whose steps all completed has no step to start, so no
	// step end would ever close it.
	if !slices.ContainsFunc(stepRuns, func(sr domain.PipelineStepRun) bool { return !sr.Status.IsTerminal() }) {
		if err := e.progression().checkPipelineCompletion(ctx, wfRun.ID, wc); err != nil {
			return err
		}
		wfRun.Status, wfRun.FinishedAt = wc.run.Status, wc.run.FinishedAt
		return nil
	}
	return e.progression().startAndFinish(ctx, wc, ready)
}

func (e *PipelineEngine) applyCanaryRouting(ctx context.Context, wf *domain.Pipeline) error {
	if wf.NoCanary {
		return nil
	}
	scope, err := store.NewProjectScope(wf.ProjectID)
	if err != nil {
		return fmt.Errorf("load pipeline canary: %w", err)
	}
	canary, err := e.store.GetLatestPipelineCanary(ctx, scope, wf.ID)
	if err != nil {
		if errors.Is(err, domain.ErrCanaryNotFound) {
			return nil
		}
		return fmt.Errorf("load pipeline canary: %w", err)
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
	version, err := e.store.GetPipelineVersionScoped(ctx, scope, wf.ID, resolved)
	if err != nil {
		return fmt.Errorf("load canary pipeline version %d: %w", resolved, err)
	}
	applyPipelineVersion(wf, version)
	return nil
}

func applyPipelineVersion(wf *domain.Pipeline, version *domain.PipelineVersion) {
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
	wf.CronOverlapPolicy = version.CronOverlapPolicy
	wf.UndoOnFailure = version.UndoOnFailure
}
