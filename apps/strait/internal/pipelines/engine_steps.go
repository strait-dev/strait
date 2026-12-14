package pipelines

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"time"

	"github.com/samber/lo"
	"go.opentelemetry.io/otel"

	"strait/internal/domain"
	"strait/internal/fanout"
	"strait/internal/queue"
	"strait/internal/store"
	"strait/internal/telemetry"
)

// maxEventKeyLen is the longest event key a waiting step may render.
const maxEventKeyLen = 512

func pipelineApprovalID(stepRunID string) string {
	return "approval:" + stepRunID
}

func pipelineApprovalEventKey(pipelineRunID, stepRef string) string {
	return "approval:" + pipelineRunID + ":" + stepRef
}

func pipelineApprovalEventTriggerID(stepRunID string) string {
	return "evt:approval:" + stepRunID
}

func pipelineCostGateApprovalID(stepRunID string) string {
	return "costgate:" + stepRunID
}

func pipelineEventTriggerID(stepRunID string) string {
	return "evt:" + stepRunID
}

func pipelineSleepTriggerID(stepRunID string) string {
	return "slp:" + stepRunID
}

func pipelineSleepEventKey(pipelineRunID, stepRef string) string {
	return "sleep:" + pipelineRunID + ":" + stepRef
}

func (e *PipelineEngine) startStep(
	ctx context.Context,
	stepRun *domain.PipelineStepRun,
	step *domain.PipelineStep,
	wfRun *domain.PipelineRun,
	mergedPayload json.RawMessage,
) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "pipeline.startStep")
	defer span.End()
	telemetry.AddSentryBreadcrumb(ctx, "pipeline.step", "pipeline step starting", map[string]any{
		keyPipelineID:      wfRun.PipelineID,
		keyPipelineRunID:   wfRun.ID,
		"pipeline_step_id": step.ID,
		keyStepRunID:       stepRun.ID,
		keyStepRef:         step.StepRef,
		"step_type":        string(step.StepType),
		keyProjectID:       wfRun.ProjectID,
		"job_id":           step.JobID,
	})

	now := time.Now()
	switch step.StepType {
	case domain.PipelineStepTypeApproval:
		return e.startApprovalStep(ctx, stepRun, step, wfRun, now)
	case domain.PipelineStepTypeWaitForEvent:
		return e.startWaitForEventStep(ctx, stepRun, step, wfRun, now)
	case domain.PipelineStepTypeSleep:
		return e.startSleepStep(ctx, stepRun, step, wfRun, now)
	case domain.PipelineStepTypeSubPipeline:
		return e.startSubPipelineStep(ctx, stepRun, step, wfRun, mergedPayload, now)
	default:
		held, err := e.holdAtCostGate(ctx, stepRun, step, wfRun, now)
		if err != nil || held {
			return err
		}
		return e.startJobSteps(ctx, []jobStepStart{e.jobStepStart(stepRun, step, wfRun, mergedPayload)})
	}
}

// waitFor makes a step wait. write stores what it waits for together with the
// step's waiting status.
func (e *PipelineEngine) waitFor(
	ctx context.Context,
	stepRun *domain.PipelineStepRun,
	step *domain.PipelineStep,
	wfRun *domain.PipelineRun,
	now time.Time,
	detail map[string]any,
	write func(context.Context) error,
) error {
	if err := write(ctx); err != nil {
		return err
	}
	e.afterTransition(ctx, stepRun.Status, domain.StepWaiting)
	stepRun.Status = domain.StepWaiting
	stepRun.StartedAt = &now
	data := map[string]any{
		keyPipelineRunID: wfRun.ID,
		keyStepRunID:     stepRun.ID,
		keyStepRef:       step.StepRef,
		"step_type":      string(step.StepType),
		keyProjectID:     wfRun.ProjectID,
	}
	maps.Copy(data, detail)
	telemetry.AddSentryBreadcrumb(ctx, "pipeline.step", "pipeline step waiting", data)
	return nil
}

// waitForApproval makes a step wait for a person to decide approval and tells
// the project's notification channels once that is committed.
func (e *PipelineEngine) waitForApproval(
	ctx context.Context,
	stepRun *domain.PipelineStepRun,
	step *domain.PipelineStep,
	wfRun *domain.PipelineRun,
	approval *domain.PipelineStepApproval,
) error {
	err := e.waitFor(ctx, stepRun, step, wfRun, approval.RequestedAt, nil, func(ctx context.Context) error {
		return e.store.MarkApprovalStepWaiting(ctx, stepRun.ID, approval.RequestedAt, approval)
	})
	if err != nil {
		return err
	}
	e.notifyApprovalRequested(ctx, approval, stepRun, wfRun)
	return nil
}

// waitSeconds is how long a wait stands: the default when none is set, and no
// more than the longest allowed.
func waitSeconds(configured int) int {
	if configured <= 0 {
		return domain.DefaultEventTimeoutSecs
	}
	return min(configured, domain.MaxEventTimeoutSecs)
}

func (e *PipelineEngine) startApprovalStep(
	ctx context.Context,
	stepRun *domain.PipelineStepRun,
	step *domain.PipelineStep,
	wfRun *domain.PipelineRun,
	now time.Time,
) error {
	approval := &domain.PipelineStepApproval{
		ID:                pipelineApprovalID(stepRun.ID),
		PipelineRunID:     wfRun.ID,
		PipelineStepRunID: stepRun.ID,
		Approvers:         slices.Clone(step.ApprovalApprovers),
		Status:            domain.ApprovalStatusPending,
		RequestedAt:       now,
	}
	if step.ApprovalTimeoutSecs > 0 {
		expiresAt := now.Add(time.Duration(step.ApprovalTimeoutSecs) * time.Second)
		approval.ExpiresAt = &expiresAt
	}
	if err := e.waitForApproval(ctx, stepRun, step, wfRun, approval); err != nil {
		return fmt.Errorf("mark approval step waiting: %w", err)
	}

	// An event trigger beside the approval lists it with the run's other waits.
	// The approval stands without it.
	timeoutSecs := waitSeconds(step.ApprovalTimeoutSecs)
	environmentID, err := e.waitEnvironment(ctx, wfRun)
	trigger := &domain.EventTrigger{
		ID:                pipelineApprovalEventTriggerID(stepRun.ID),
		EventKey:          pipelineApprovalEventKey(wfRun.ID, step.StepRef),
		ProjectID:         wfRun.ProjectID,
		EnvironmentID:     environmentID,
		SourceType:        domain.EventSourcePipelineStep,
		PipelineRunID:     wfRun.ID,
		PipelineStepRunID: stepRun.ID,
		Status:            domain.EventTriggerStatusWaiting,
		TimeoutSecs:       timeoutSecs,
		RequestedAt:       now,
		ExpiresAt:         now.Add(time.Duration(timeoutSecs) * time.Second),
	}
	// A wait whose environment cannot be told is not written: it would sit in no environment.
	if err == nil {
		err = e.attempt(ctx, func(ctx context.Context, store EngineStore) error {
			return store.CreateEventTrigger(ctx, trigger)
		})
	}
	if err != nil {
		e.logger.Warn("failed to create event trigger for approval step (non-fatal)", "step_ref", step.StepRef, "error", err)
	}
	return nil
}

// holdAtCostGate makes a job step wait for approval when the estimated cost of
// its job is over the step's threshold, and reports that it did. A job with no
// estimate passes.
func (e *PipelineEngine) holdAtCostGate(
	ctx context.Context,
	stepRun *domain.PipelineStepRun,
	step *domain.PipelineStep,
	wfRun *domain.PipelineRun,
	now time.Time,
) (bool, error) {
	if step.CostGateThresholdMicrousd <= 0 || step.JobID == "" {
		return false, nil
	}
	scope, err := projectScopeOf(wfRun.ProjectID)
	if err != nil {
		return false, err
	}
	estimate, err := e.store.GetJobCostEstimateScoped(ctx, scope, step.JobID)
	if err != nil || estimate == nil || estimate.AvgCostMicrousd <= step.CostGateThresholdMicrousd {
		return false, nil //nolint:nilerr // a job whose cost cannot be estimated passes the gate
	}

	expiresAt := now.Add(time.Duration(waitSeconds(step.CostGateTimeoutSecs)) * time.Second)
	approval := &domain.PipelineStepApproval{
		ID:                pipelineCostGateApprovalID(stepRun.ID),
		PipelineRunID:     wfRun.ID,
		PipelineStepRunID: stepRun.ID,
		Approvers:         []string{},
		Status:            domain.ApprovalStatusPending,
		RequestedAt:       now,
		ExpiresAt:         &expiresAt,
	}
	if err := e.waitForApproval(ctx, stepRun, step, wfRun, approval); err != nil {
		return false, fmt.Errorf("mark cost gate step waiting: %w", err)
	}
	e.logger.Info("cost gate triggered",
		"pipeline_run_id", wfRun.ID,
		"step_ref", step.StepRef,
		"job_id", step.JobID,
		"avg_cost_microusd", estimate.AvgCostMicrousd,
		"threshold_microusd", step.CostGateThresholdMicrousd,
	)
	return true, nil
}

// jobStepStart is a job step about to start.
type jobStepStart struct {
	stepRun *domain.PipelineStepRun
	step    *domain.PipelineStep
	wfRun   *domain.PipelineRun
	run     *domain.JobRun
}

func (e *PipelineEngine) jobStepStart(
	stepRun *domain.PipelineStepRun,
	step *domain.PipelineStep,
	wfRun *domain.PipelineRun,
	mergedPayload json.RawMessage,
) jobStepStart {
	renderedStepPayload := renderStepPayload(step.Payload, wfRun.Payload, mergedPayload)
	jobRun := &domain.JobRun{
		JobID:               step.JobID,
		ProjectID:           wfRun.ProjectID,
		Tags:                wfRun.Tags,
		Payload:             mergePayloads(wfRun.Payload, renderedStepPayload, mergedPayload),
		TriggeredBy:         domain.TriggerPipeline,
		PipelineStepRunID:   stepRun.ID,
		TimeoutSecsOverride: step.TimeoutSecsOverride,
		MaxAttemptsOverride: step.RetryMaxAttempts,
		CreatedBy:           "system:pipeline",
	}
	// Propagate W3C trace context from pipeline run to child job runs.
	if len(wfRun.TraceContext) > 0 {
		jobRun.Metadata = make(map[string]string, 2)
		if tp, ok := wfRun.TraceContext["traceparent"]; ok {
			jobRun.Metadata[domain.RunMetadataTraceParent] = tp
		}
		if ts, ok := wfRun.TraceContext["tracestate"]; ok {
			jobRun.Metadata[domain.RunMetadataTraceState] = ts
		}
	}
	return jobStepStart{stepRun: stepRun, step: step, wfRun: wfRun, run: jobRun}
}

// startOrCollect starts a step, or adds a job step to jobs so that the ready
// ones start together with startJobSteps. It reports whether the step counts as
// running.
func (e *PipelineEngine) startOrCollect(
	ctx context.Context,
	stepRun *domain.PipelineStepRun,
	step *domain.PipelineStep,
	wfRun *domain.PipelineRun,
	mergedPayload json.RawMessage,
	jobs *[]jobStepStart,
) (bool, error) {
	if isPlainJobStep(step) {
		*jobs = append(*jobs, e.jobStepStart(stepRun, step, wfRun, mergedPayload))
		return true, nil
	}
	if err := e.startStep(ctx, stepRun, step, wfRun, mergedPayload); err != nil {
		return false, err
	}
	return stepRun.Status == domain.StepRunning, nil
}

// isPlainJobStep reports whether starting step only creates its job run: it is
// not another kind of step and has no cost gate to check.
func isPlainJobStep(step *domain.PipelineStep) bool {
	switch step.StepType {
	case domain.PipelineStepTypeApproval, domain.PipelineStepTypeWaitForEvent,
		domain.PipelineStepTypeSleep, domain.PipelineStepTypeSubPipeline:
		return false
	default:
		return step.CostGateThresholdMicrousd <= 0 || step.JobID == ""
	}
}

// runBatchQueue creates several job runs at once.
type runBatchQueue interface {
	EnqueueRuns(ctx context.Context, runs []*domain.JobRun) error
}

// stepStartQueue creates a job run on the transition's transaction together with
// the write that marks its step running.
type stepStartQueue interface {
	EnqueueStarting(ctx context.Context, run *domain.JobRun, start *store.StepStartWrite) error
}

// startJobSteps creates the job runs and marks their steps running. Inside a
// transition both happen or neither does.
//
//nolint:cyclop,gocognit,gocyclo // Enqueues job runs and moves their steps in one transaction.
func (e *PipelineEngine) startJobSteps(ctx context.Context, starts []jobStepStart) error {
	if len(starts) == 0 {
		return nil
	}
	now := time.Now()
	if one, ok := e.queue.(stepStartQueue); ok && len(starts) == 1 {
		// One step starts in the statement that creates its run.
		write := &store.StepStartWrite{StepRunID: starts[0].stepRun.ID, StartedAt: now}
		if err := one.EnqueueStarting(ctx, starts[0].run, write); err != nil {
			return fmt.Errorf("enqueue step job run: %w", err)
		}
		if !write.Started() {
			return fmt.Errorf("set step runs running: start step runs: %w", store.ErrStepRunStarted)
		}
		e.markStarted(ctx, starts, now)
		return nil
	}
	if batch, ok := e.queue.(runBatchQueue); ok {
		runs := make([]*domain.JobRun, len(starts))
		for i := range starts {
			runs[i] = starts[i].run
		}
		if err := batch.EnqueueRuns(ctx, runs); err != nil {
			return fmt.Errorf("enqueue step job runs: %w", err)
		}
	} else {
		for i := range starts {
			if err := queue.EnqueueWithRetry(ctx, e.queue, starts[i].run, queue.DefaultInternalEnqueueRetryConfig()); err != nil {
				return fmt.Errorf("enqueue step job run: %w", err)
			}
		}
	}

	stepRunIDs := make([]string, len(starts))
	jobRunIDs := make([]string, len(starts))
	for i := range starts {
		stepRunIDs[i], jobRunIDs[i] = starts[i].stepRun.ID, starts[i].run.ID
	}
	if err := e.store.StartStepRuns(ctx, stepRunIDs, jobRunIDs, now); err != nil {
		return fmt.Errorf("set step runs running: %w", err)
	}
	e.markStarted(ctx, starts, now)
	return nil
}

// markStarted mirrors in memory what the database holds once the steps are running.
func (e *PipelineEngine) markStarted(ctx context.Context, starts []jobStepStart, now time.Time) {
	for i := range starts {
		start := &starts[i]
		e.afterTransition(ctx, start.stepRun.Status, domain.StepRunning)
		start.stepRun.Status = domain.StepRunning
		start.stepRun.StartedAt = &now
		start.stepRun.JobRunID = start.run.ID
		telemetry.AddSentryBreadcrumb(ctx, "pipeline.step", "pipeline step enqueued", map[string]any{
			keyPipelineRunID: start.wfRun.ID,
			keyStepRunID:     start.stepRun.ID,
			keyStepRef:       start.step.StepRef,
			keyProjectID:     start.wfRun.ProjectID,
			"job_id":         start.step.JobID,
			"job_run_id":     start.run.ID,
		})
	}
}

// attempt runs a write whose failure must not fail the transition around it.
// Inside one it runs on a savepoint, because a failed statement aborts the
// transaction.
func (e *PipelineEngine) attempt(ctx context.Context, fn func(context.Context, EngineStore) error) error {
	if e.effects == nil {
		return fn(ctx, e.store)
	}
	return e.store.RunInTx(ctx, func(ctx context.Context, q *store.Queries) error {
		return fn(ctx, q)
	})
}

func (e *PipelineEngine) afterTransition(ctx context.Context, from, to domain.StepRunStatus) {
	e.after(ctx, func(ctx context.Context) { recordPipelineStepTransition(ctx, string(from), string(to)) })
}

func (e *PipelineEngine) notifyApprovalRequested(
	ctx context.Context,
	approval *domain.PipelineStepApproval,
	stepRun *domain.PipelineStepRun,
	wfRun *domain.PipelineRun,
) {
	root := e.outside()
	e.after(ctx, func(ctx context.Context) {
		root.enqueueApprovalNotifications(ctx, approval, stepRun, wfRun)
	})
}

// startSubPipelineStep triggers a child pipeline for a sub_pipeline step.
//
//nolint:maintidx // Starts a child run and moves its step in one transition; it stays whole.
func (e *PipelineEngine) startSubPipelineStep(
	ctx context.Context,
	stepRun *domain.PipelineStepRun,
	step *domain.PipelineStep,
	wfRun *domain.PipelineRun,
	mergedPayload json.RawMessage,
	now time.Time,
) error {
	maxDepth := step.MaxNestingDepth
	if maxDepth <= 0 {
		maxDepth = e.maxNestingDepth
	}
	currentDepth, err := e.getNestingDepth(ctx, wfRun)
	if err != nil {
		return fmt.Errorf("get nesting depth: %w", err)
	}
	if currentDepth >= maxDepth {
		return fmt.Errorf("sub-pipeline nesting depth %d exceeds max allowed %d for step %s", currentDepth, maxDepth, step.StepRef)
	}

	if err := e.setStepRunStatus(ctx, wfRun.ProjectID, stepRun.ID, domain.StepRunning, map[string]any{fieldStartedAt: now}); err != nil {
		return fmt.Errorf("set sub-pipeline step running: %w", err)
	}
	e.afterTransition(ctx, stepRun.Status, domain.StepRunning)
	stepRun.Status = domain.StepRunning
	stepRun.StartedAt = &now
	telemetry.AddSentryBreadcrumb(ctx, "pipeline.step", "pipeline subpipeline step running", map[string]any{
		keyPipelineRunID:    wfRun.ID,
		keyStepRunID:        stepRun.ID,
		keyStepRef:          step.StepRef,
		keyProjectID:        wfRun.ProjectID,
		"sub_pipeline_id":   step.SubPipelineID,
		"max_nesting_depth": maxDepth,
	})

	renderedStepPayload := renderStepPayload(step.Payload, wfRun.Payload, mergedPayload)
	payload := mergePayloads(wfRun.Payload, renderedStepPayload, mergedPayload)

	childRun, err := e.TriggerSubPipeline(ctx, step.SubPipelineID, wfRun.ProjectID, payload, domain.TriggerPipeline, wfRun.ID, stepRun.ID)
	if err != nil {
		return fmt.Errorf("trigger sub-pipeline for step %s: %w", step.StepRef, err)
	}

	e.logger.Info("sub-pipeline triggered",
		"parent_pipeline_run_id", wfRun.ID,
		"child_pipeline_run_id", childRun.ID,
		"step_ref", step.StepRef,
		"sub_pipeline_id", step.SubPipelineID,
		"nesting_depth", currentDepth+1,
	)
	telemetry.AddSentryBreadcrumb(ctx, "pipeline.state", "subpipeline triggered", map[string]any{
		"parent_pipeline_run_id": wfRun.ID,
		"child_pipeline_run_id":  childRun.ID,
		keyStepRunID:             stepRun.ID,
		keyStepRef:               step.StepRef,
		keyProjectID:             wfRun.ProjectID,
		"nesting_depth":          currentDepth + 1,
	})

	return nil
}

// startWaitForEventStep pauses execution until an external event is received.
// No goroutine is held: the wait is a database row.
//
//nolint:maintidx // Creates the wait and moves its step in one transition; it stays whole.
func (e *PipelineEngine) startWaitForEventStep(
	ctx context.Context,
	stepRun *domain.PipelineStepRun,
	step *domain.PipelineStep,
	wfRun *domain.PipelineRun,
	now time.Time,
) error {
	// Render event key template against pipeline payload BEFORE any status changes,
	// so we fail fast without leaving the step in a stuck waiting state.
	renderedKey := renderStringTemplate(step.EventKey, wfRun.Payload)
	if renderedKey == "" {
		return fmt.Errorf("event_key is empty for step %s", step.StepRef)
	}
	if len(renderedKey) > maxEventKeyLen {
		return fmt.Errorf("event_key exceeds %d characters for step %s", maxEventKeyLen, step.StepRef)
	}
	for i := range len(renderedKey) {
		if renderedKey[i] < ' ' {
			return fmt.Errorf("event_key contains invalid control characters for step %s", step.StepRef)
		}
	}

	timeoutSecs := waitSeconds(step.EventTimeoutSecs)
	expiresAt := now.Add(time.Duration(timeoutSecs) * time.Second)

	environmentID, err := e.waitEnvironment(ctx, wfRun)
	if err != nil {
		return fmt.Errorf("record environment of wait for step %s: %w", step.StepRef, err)
	}
	trigger := &domain.EventTrigger{
		ID:                pipelineEventTriggerID(stepRun.ID),
		EventKey:          renderedKey,
		ProjectID:         wfRun.ProjectID,
		EnvironmentID:     environmentID,
		SourceType:        domain.EventSourcePipelineStep,
		PipelineRunID:     wfRun.ID,
		PipelineStepRunID: stepRun.ID,
		Status:            domain.EventTriggerStatusWaiting,
		TimeoutSecs:       timeoutSecs,
		RequestedAt:       now,
		ExpiresAt:         expiresAt,
		NotifyURL:         step.EventNotifyURL,
		FilterExpr:        step.EventFilterExpr,
	}

	detail := map[string]any{"timeout_secs": timeoutSecs, keyExpiresAt: expiresAt.Format(time.RFC3339)}
	err = e.waitFor(ctx, stepRun, step, wfRun, now, detail, func(ctx context.Context) error {
		// The trigger goes first, so a key that cannot be taken leaves the step as it was.
		if err := e.store.CreateEventTrigger(ctx, trigger); err != nil {
			if errors.Is(err, store.ErrEventKeyConflict) {
				return fmt.Errorf("event key %q already in use, use a unique key pattern like {pipeline_id}:{run_id}:{step_ref}: %w", renderedKey, err)
			}
			return fmt.Errorf("create event trigger for step %s: %w", step.StepRef, err)
		}
		if err := e.setStepRunStatus(ctx, wfRun.ProjectID, stepRun.ID, domain.StepWaiting, map[string]any{fieldStartedAt: now}); err != nil {
			return fmt.Errorf("set wait_for_event step waiting: %w", err)
		}
		e.after(ctx, func(ctx context.Context) { e.recordEventTriggerCreated(ctx, trigger) })
		return nil
	})
	if err != nil {
		return err
	}

	e.logger.Info("wait_for_event step started",
		"pipeline_run_id", wfRun.ID,
		"step_ref", step.StepRef,
		"event_key", renderedKey,
		"expires_at", expiresAt,
	)

	return nil
}

// startSleepStep creates a "sleep" event trigger that the reaper will complete
// when the expiry time is reached. No goroutine is held.
//
//nolint:maintidx // Creates the timer and moves its step in one transition; it stays whole.
func (e *PipelineEngine) startSleepStep(
	ctx context.Context,
	stepRun *domain.PipelineStepRun,
	step *domain.PipelineStep,
	wfRun *domain.PipelineRun,
	now time.Time,
) error {
	durationSecs := step.SleepDurationSecs
	if durationSecs <= 0 {
		durationSecs = domain.DefaultSleepDurationSecs
	}
	if durationSecs > domain.MaxSleepDurationSecs {
		return fmt.Errorf("sleep duration %d exceeds maximum %d", durationSecs, domain.MaxSleepDurationSecs)
	}
	expiresAt := now.Add(time.Duration(durationSecs) * time.Second)

	environmentID, err := e.waitEnvironment(ctx, wfRun)
	if err != nil {
		return fmt.Errorf("record environment of sleep for step %s: %w", step.StepRef, err)
	}
	trigger := &domain.EventTrigger{
		ID:                pipelineSleepTriggerID(stepRun.ID),
		EventKey:          pipelineSleepEventKey(wfRun.ID, step.StepRef),
		ProjectID:         wfRun.ProjectID,
		EnvironmentID:     environmentID,
		SourceType:        domain.EventSourcePipelineStep,
		PipelineRunID:     wfRun.ID,
		PipelineStepRunID: stepRun.ID,
		Status:            domain.EventTriggerStatusWaiting,
		TriggerType:       domain.TriggerTypeSleep,
		TimeoutSecs:       durationSecs,
		RequestedAt:       now,
		ExpiresAt:         expiresAt,
	}

	detail := map[string]any{"duration_secs": durationSecs, keyExpiresAt: expiresAt.Format(time.RFC3339)}
	err = e.waitFor(ctx, stepRun, step, wfRun, now, detail, func(ctx context.Context) error {
		// The trigger goes first, so one that cannot be written leaves the step as it was.
		if err := e.store.CreateEventTrigger(ctx, trigger); err != nil {
			return fmt.Errorf("create sleep trigger for step %s: %w", step.StepRef, err)
		}
		if err := e.setStepRunStatus(ctx, wfRun.ProjectID, stepRun.ID, domain.StepWaiting, map[string]any{fieldStartedAt: now}); err != nil {
			return fmt.Errorf("set sleep step waiting: %w", err)
		}
		e.after(ctx, func(ctx context.Context) { e.recordEventTriggerCreated(ctx, trigger) })
		return nil
	})
	if err != nil {
		return err
	}

	e.logger.Info("sleep step started",
		"pipeline_run_id", wfRun.ID,
		"step_ref", step.StepRef,
		"duration_secs", durationSecs,
		"expires_at", expiresAt,
	)

	return nil
}

// getNestingDepth calculates how deeply nested a pipeline run is by walking up the parent chain.
func (e *PipelineEngine) getNestingDepth(ctx context.Context, wfRun *domain.PipelineRun) (int, error) {
	scope, err := projectScopeOf(wfRun.ProjectID)
	if err != nil {
		return 0, err
	}
	depth := 0
	current := wfRun
	seen := make(map[string]struct{})

	for current.ParentPipelineRunID != "" {
		if _, ok := seen[current.ParentPipelineRunID]; ok {
			return depth, fmt.Errorf("circular parent reference detected at %s", current.ParentPipelineRunID)
		}
		seen[current.ID] = struct{}{}
		depth++

		parent, err := e.store.GetPipelineRunScoped(ctx, scope, current.ParentPipelineRunID)
		if err != nil {
			return depth, fmt.Errorf("get parent pipeline run %s: %w", current.ParentPipelineRunID, err)
		}
		if parent == nil {
			break
		}
		current = parent
	}

	return depth, nil
}

const parentOutputsKey = "parent_outputs"

// renderStepPayload fills the placeholders of a step's payload with the values of the trigger payload
// and, under parent_outputs, of what the step's dependencies returned. Only a payload that names the
// parent outputs pays for putting them together.
func renderStepPayload(stepPayload, triggerPayload, parentOutputs json.RawMessage) json.RawMessage {
	if isBlankRaw(parentOutputs) || !bytes.Contains(stepPayload, []byte(parentOutputsKey)) {
		return renderTemplateVars(stepPayload, triggerPayload)
	}
	if firstNonSpaceByte(triggerPayload) != '{' {
		triggerPayload = nil
	}
	return renderTemplateVars(stepPayload, mergeObjectPayloads(triggerPayload, nil, parentOutputs))
}

func mergePayloads(triggerPayload, stepPayload, parentOutputs json.RawMessage) json.RawMessage {
	triggerKind := firstNonSpaceByte(triggerPayload)
	stepKind := firstNonSpaceByte(stepPayload)
	parentBlank := firstNonSpaceByte(parentOutputs) == 0
	triggerBlank := triggerKind == 0
	stepBlank := stepKind == 0
	if parentBlank {
		if stepBlank {
			return cloneRaw(triggerPayload)
		}
		if triggerBlank || triggerKind != '{' || stepKind != '{' {
			return cloneRaw(stepPayload)
		}
	}

	return mergeObjectPayloads(triggerPayload, stepPayload, parentOutputs)
}

// mergeObjectPayloads lays the step payload over the trigger payload key by key
// and adds the parent outputs. A value is never decoded, so a number keeps every
// digit. The keys of the result are sorted. When a payload is not an object, the
// step payload wins whole, or the trigger payload without one.
func mergeObjectPayloads(triggerPayload, stepPayload, parentOutputs json.RawMessage) json.RawMessage {
	whole := func() json.RawMessage {
		if !isBlankRaw(stepPayload) {
			return cloneRaw(stepPayload)
		}
		return cloneRaw(triggerPayload)
	}

	merged := make(map[string]json.RawMessage)
	for _, payload := range []json.RawMessage{triggerPayload, stepPayload} {
		if isBlankRaw(payload) {
			continue
		}
		var fields map[string]json.RawMessage
		if err := json.Unmarshal(payload, &fields); err != nil || fields == nil {
			return whole()
		}
		maps.Copy(merged, fields)
	}
	if !isBlankRaw(parentOutputs) {
		merged[parentOutputsKey] = parentOutputs
	}

	var out bytes.Buffer
	encoder := json.NewEncoder(&out)
	encoder.SetEscapeHTML(false)
	if err := encoder.Encode(merged); err != nil {
		slog.Warn("mergePayloads: failed to marshal merged payload, falling back", "error", err)
		return whole()
	}
	return bytes.TrimSuffix(out.Bytes(), []byte{'\n'})
}

func isBlankRaw(in json.RawMessage) bool {
	return firstNonSpaceByte(in) == 0
}

func firstNonSpaceByte(in json.RawMessage) byte {
	for _, b := range in {
		switch b {
		case ' ', '\n', '\r', '\t':
			continue
		default:
			return b
		}
	}
	return 0
}

func cloneRaw(in json.RawMessage) json.RawMessage {
	if len(in) == 0 {
		return nil
	}
	out := make(json.RawMessage, len(in))
	copy(out, in)
	return out
}

// enqueueApprovalNotification creates notification deliveries for all enabled
// notification channels that hear of the pipeline run, for a given approval event.
func (e *PipelineEngine) enqueueApprovalNotification(ctx context.Context, wfRun *domain.PipelineRun, eventType string, payload map[string]any) {
	projectID := wfRun.ProjectID
	scope, err := projectScopeOf(projectID)
	if err != nil {
		e.logger.Warn("failed to scope notification channels for approval", "project_id", projectID, "error", err)
		return
	}
	channels, err := e.store.ListEnabledNotificationChannelsScoped(ctx, scope)
	if err != nil {
		e.logger.Warn("failed to list notification channels for approval", "project_id", projectID, "error", err)
		return
	}
	channels = lo.Filter(channels, func(ch domain.NotificationChannel, _ int) bool { return ch.Receives(wfRun.EnvironmentID) })
	if len(channels) == 0 {
		return
	}

	payloadBytes, marshalErr := json.Marshal(payload)
	if marshalErr != nil {
		e.logger.Warn("failed to marshal approval notification payload", "error", marshalErr)
		return
	}

	deliveries := lo.Map(channels, func(ch domain.NotificationChannel, _ int) domain.NotificationDelivery {
		return domain.NotificationDelivery{ChannelID: ch.ID, ProjectID: projectID, EventType: eventType, Payload: payloadBytes}
	})
	for i, err := range fanout.Notifications(ctx, e.store, deliveries) {
		if err != nil {
			e.logger.Warn("failed to create notification delivery",
				"channel_id", deliveries[i].ChannelID, "event_type", eventType, "error", err)
		}
	}
}

// enqueueApprovalNotifications creates notification deliveries for all enabled
// notification channels in the project when an approval is requested.
func (e *PipelineEngine) enqueueApprovalNotifications(
	ctx context.Context,
	approval *domain.PipelineStepApproval,
	stepRun *domain.PipelineStepRun,
	wfRun *domain.PipelineRun,
) {
	e.enqueueApprovalNotification(ctx, wfRun, domain.NotificationEventApprovalRequested, map[string]any{
		keyApprovalID:    approval.ID,
		keyPipelineRunID: wfRun.ID,
		keyPipelineID:    wfRun.PipelineID,
		keyStepRef:       stepRun.StepRef,
		"approvers":      approval.Approvers,
		"requested_at":   approval.RequestedAt,
		keyExpiresAt:     approval.ExpiresAt,
	})
}
