package api

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/danielgtaylor/huma/v2"

	"strait/internal/approvals"
	"strait/internal/domain"
	"strait/internal/eventfilter"
	"strait/internal/pipelines"
	"strait/internal/store"
)

func pipelineStepsFromRequests(stepReqs []pipelineStepRequest) []domain.PipelineStep {
	steps := make([]domain.PipelineStep, 0, len(stepReqs))
	for i := range stepReqs {
		stepReq := &stepReqs[i]
		steps = append(steps, domain.PipelineStep{
			JobID:                     stepReq.JobID,
			StepRef:                   stepReq.StepRef,
			DependsOn:                 stepReq.DependsOn,
			Condition:                 stepReq.Condition,
			OnFailure:                 stepReq.OnFailure,
			Payload:                   stepReq.Payload,
			StepType:                  stepReq.StepType,
			ApprovalTimeoutSecs:       stepReq.ApprovalTimeoutSecs,
			ApprovalApprovers:         stepReq.ApprovalApprovers,
			RetryMaxAttempts:          stepReq.RetryMaxAttempts,
			RetryBackoff:              stepReq.RetryBackoff,
			RetryInitialDelaySecs:     stepReq.RetryInitialDelaySecs,
			RetryMaxDelaySecs:         stepReq.RetryMaxDelaySecs,
			TimeoutSecsOverride:       stepReq.TimeoutSecsOverride,
			OutputTransform:           stepReq.OutputTransform,
			SubPipelineID:             stepReq.SubPipelineID,
			MaxNestingDepth:           stepReq.MaxNestingDepth,
			EventKey:                  stepReq.EventKey,
			EventTimeoutSecs:          stepReq.EventTimeoutSecs,
			EventNotifyURL:            stepReq.EventNotifyURL,
			EventFilterExpr:           stepReq.EventFilterExpr,
			EventEmitKey:              stepReq.EventEmitKey,
			SleepDurationSecs:         stepReq.SleepDurationSecs,
			ConcurrencyKey:            stepReq.ConcurrencyKey,
			ResourceClass:             stepReq.ResourceClass,
			CostGateThresholdMicrousd: stepReq.CostGateThresholdMicrousd,
			CostGateTimeoutSecs:       stepReq.CostGateTimeoutSecs,
			CostGateDefaultAction:     stepReq.CostGateDefaultAction,
			ExpectedDurationSecs:      stepReq.ExpectedDurationSecs,
			StageNotifications:        stepReq.StageNotifications,
			CompensationJobID:         stepReq.CompensationJobID,
			CompensationTimeoutSecs:   stepReq.CompensationTimeoutSecs,
		})
	}
	return steps
}

// validatePipelineStepProjectReferences holds every job and sub-pipeline of the
// steps to the pipeline's project. Its errors name their status.
func (s *Server) validatePipelineStepProjectReferences(ctx context.Context, projectID string, steps []pipelineStepRequest) error {
	seenJobs := make(map[string]struct{})
	for i := range steps {
		step := &steps[i]
		for _, jobID := range []string{step.JobID, step.CompensationJobID} {
			if jobID == "" {
				continue
			}
			if _, ok := seenJobs[jobID]; ok {
				continue
			}
			seenJobs[jobID] = struct{}{}
			if err := s.checkStepJob(ctx, projectID, step.StepRef, jobID); err != nil {
				return err
			}
		}
		if err := s.checkStepSubPipeline(ctx, projectID, *step); err != nil {
			return err
		}
	}
	return nil
}

func (s *Server) checkStepJob(ctx context.Context, projectID, stepRef, jobID string) error {
	job, err := s.projectJob(ctx, jobID)
	if errors.Is(err, store.ErrJobNotFound) {
		return huma.Error400BadRequest(fmt.Sprintf("step %s references unknown job %s", stepRef, jobID))
	}
	if err != nil {
		return internalError("failed to check the jobs of the pipeline", fmt.Errorf("get job of step %s: %w", stepRef, err))
	}
	if job != nil && job.ProjectID != projectID {
		return huma.Error400BadRequest(fmt.Sprintf("step %s references job outside pipeline project", stepRef))
	}
	return nil
}

func (s *Server) checkStepSubPipeline(ctx context.Context, projectID string, step pipelineStepRequest) error {
	if step.SubPipelineID == "" {
		return nil
	}
	wf, err := s.tenantPipeline(ctx, step.SubPipelineID)
	if errors.Is(err, store.ErrPipelineNotFound) {
		return huma.Error400BadRequest(fmt.Sprintf("step %s references unknown sub_pipeline %s", step.StepRef, step.SubPipelineID))
	}
	if err != nil {
		return internalError("failed to check the sub-pipelines of the pipeline", fmt.Errorf("get sub_pipeline of step %s: %w", step.StepRef, err))
	}
	if wf != nil && wf.ProjectID != projectID {
		return huma.Error400BadRequest(fmt.Sprintf("step %s references sub_pipeline outside pipeline project", step.StepRef))
	}
	return nil
}

func (s *Server) validatePipelinePolicy(ctx context.Context, projectID string, steps []domain.PipelineStep) error {
	scope, err := store.NewProjectScope(projectID)
	if err != nil {
		return fmt.Errorf("load pipeline policy: %w", err)
	}
	policy, err := s.pipelineStore().GetPipelinePolicyByProjectScoped(ctx, scope)
	if err != nil {
		return fmt.Errorf("load pipeline policy: %w", err)
	}
	return policy.CheckSteps(steps)
}

// pipelinePolicyError answers a failed validatePipelinePolicy: status with the
// rule a definition breaks, and a server error when the policy could not be read.
func pipelinePolicyError(err error, status int) error {
	if errors.Is(err, domain.ErrPipelinePolicyViolation) {
		return huma.NewError(status, err.Error())
	}
	return internalError("failed to check the pipeline policy", err)
}

const maxPipelineSteps = 1000

// maxStepRetryAttempts is the bound of max_attempts on a job and on a trigger,
// which a step's retry_max_attempts replaces for its runs.
const maxStepRetryAttempts = 100

func (s *Server) validatePipelineSteps(ctx context.Context, steps []pipelineStepRequest) error {
	if len(steps) > maxPipelineSteps {
		return fmt.Errorf("pipeline cannot have more than %d steps", maxPipelineSteps)
	}

	knownRefs, err := pipelineStepRefs(steps)
	if err != nil {
		return err
	}
	for i := range steps {
		step := &steps[i]
		if err := s.validatePipelineStepFields(ctx, *step, knownRefs); err != nil {
			return err
		}
	}
	definition := pipelineStepsFromRequests(steps)
	if !pipelines.Acyclic(definition) {
		return errors.New("pipeline has circular dependencies")
	}
	return pipelines.ValidateConditions(definition)
}

func pipelineStepRefs(steps []pipelineStepRequest) (map[string]bool, error) {
	knownRefs := make(map[string]bool, len(steps))
	for i := range steps {
		step := &steps[i]
		if step.StepRef == "" {
			return nil, errors.New("each step requires step_ref")
		}
		if knownRefs[step.StepRef] {
			return nil, fmt.Errorf("duplicate step_ref: %s", step.StepRef)
		}
		knownRefs[step.StepRef] = true
	}
	return knownRefs, nil
}

// validatePipelineStepEventFilter refuses a filter that cannot be read, and one
// on a step that waits for no event, where it would be ignored.
func validatePipelineStepEventFilter(step pipelineStepRequest, stepType domain.PipelineStepType) error {
	if len(step.EventFilterExpr) == 0 {
		return nil
	}
	if stepType != domain.PipelineStepTypeWaitForEvent {
		return fmt.Errorf("step %s: event_filter_expr is only allowed on a wait_for_event step", step.StepRef)
	}
	if err := eventfilter.Validate(step.EventFilterExpr); err != nil {
		return fmt.Errorf("step %s has invalid event_filter_expr: %w", step.StepRef, err)
	}
	return nil
}

const maxStepConcurrencyKeyLength = 128

func (s *Server) validatePipelineStepFields(ctx context.Context, step pipelineStepRequest, knownRefs map[string]bool) error {
	stepType := step.StepType.OrJob()
	if !isValidPipelineStepType(stepType) {
		return fmt.Errorf("step %s has invalid step_type %q", step.StepRef, stepType)
	}
	if err := validatePipelineStepTypeFields(step, stepType); err != nil {
		return err
	}
	if step.EventNotifyURL != "" {
		if err := s.validateWebhookURL(ctx, step.EventNotifyURL); err != nil {
			return fmt.Errorf("step %s has invalid event_notify_url: %w", step.StepRef, err)
		}
	}
	if err := validatePipelineStepEventFilter(step, stepType); err != nil {
		return err
	}
	if step.RetryMaxAttempts < 0 {
		return fmt.Errorf("step %s: retry_max_attempts must be >= 0", step.StepRef)
	}
	if step.RetryMaxAttempts > maxStepRetryAttempts {
		return fmt.Errorf("step %s: retry_max_attempts must be <= %d", step.StepRef, maxStepRetryAttempts)
	}
	if step.TimeoutSecsOverride < 0 {
		return errors.New("timeout_secs_override must be >= 0")
	}
	if len(step.ConcurrencyKey) > maxStepConcurrencyKeyLength {
		return errors.New("concurrency_key must be at most 128 characters")
	}
	if !isValidResourceClass(step.ResourceClass) {
		return errors.New("resource_class must be one of small, medium, large")
	}
	if err := checkStepKeysAndGate(step, stepType); err != nil {
		return fmt.Errorf("step %s: %w", step.StepRef, err)
	}
	return validatePipelineStepDependencies(step, knownRefs)
}

// checkStepKeysAndGate refuses an emitted event key of the server and a cost gate
// the engine would misread.
func checkStepKeysAndGate(step pipelineStepRequest, stepType domain.PipelineStepType) error {
	if strings.HasPrefix(step.EventEmitKey, domain.SpawnAwaitEventKeyPrefix) {
		return errors.New("event_emit_key: " + serverEventKeyReason)
	}
	return checkCostGate(step, stepType)
}

// The values the engine gives a cost gate's default action. Empty is reject.
const (
	costGateApprove = "approve"
	costGateReject  = "reject"
)

// checkCostGate refuses a cost gate the engine would read in a way the caller did
// not mean: on a step that runs no job, with a negative threshold or timeout, a
// timeout past the longest wait, an action it does not know, or a timeout or an
// action without a threshold, which the engine would ignore.
func checkCostGate(step pipelineStepRequest, stepType domain.PipelineStepType) error {
	switch {
	case step.CostGateThresholdMicrousd < 0:
		return errors.New("cost_gate_threshold_microusd must be >= 0")
	case step.CostGateTimeoutSecs < 0:
		return errors.New("cost_gate_timeout_secs must be >= 0")
	case step.CostGateTimeoutSecs > domain.MaxEventTimeoutSecs:
		return fmt.Errorf("cost_gate_timeout_secs must be <= %d", domain.MaxEventTimeoutSecs)
	case step.CostGateDefaultAction != "" && step.CostGateDefaultAction != costGateApprove && step.CostGateDefaultAction != costGateReject:
		return errors.New("cost_gate_default_action must be approve or reject")
	case step.CostGateThresholdMicrousd == 0 && (step.CostGateTimeoutSecs != 0 || step.CostGateDefaultAction != ""):
		return errors.New("cost_gate_timeout_secs and cost_gate_default_action need cost_gate_threshold_microusd")
	case step.CostGateThresholdMicrousd > 0 && stepType != domain.PipelineStepTypeJob:
		return errors.New("cost_gate_threshold_microusd: a cost gate is only allowed on a job step")
	}
	return nil
}

func isValidResourceClass(resourceClass string) bool {
	switch resourceClass {
	case "", "small", "medium", "large":
		return true
	default:
		return false
	}
}

func validatePipelineStepTypeFields(step pipelineStepRequest, stepType domain.PipelineStepType) error {
	switch stepType {
	case domain.PipelineStepTypeJob:
		if step.JobID == "" {
			return errors.New("job steps require job_id")
		}
	case domain.PipelineStepTypeApproval:
		return checkApprovalStep(step)
	case domain.PipelineStepTypeSubPipeline:
		return checkSubPipelineStep(step)
	case domain.PipelineStepTypeWaitForEvent:
		return checkWaitStep(step)
	case domain.PipelineStepTypeSleep:
		return checkSleepStep(step)
	}
	return nil
}

func checkApprovalStep(step pipelineStepRequest) error {
	if len(step.ApprovalApprovers) == 0 {
		return errors.New("approval steps require approval_approvers")
	}
	if err := approvals.CheckApprovers(step.ApprovalApprovers); err != nil {
		return fmt.Errorf("approval_approvers: %w", err)
	}
	if step.ApprovalTimeoutSecs < 0 {
		return errors.New("approval_timeout_secs must be >= 0")
	}
	return nil
}

func checkSubPipelineStep(step pipelineStepRequest) error {
	if step.SubPipelineID == "" {
		return errors.New("sub_pipeline steps require sub_pipeline_id")
	}
	if step.JobID != "" {
		return errors.New("sub_pipeline steps must not have job_id")
	}
	if step.MaxNestingDepth < 0 {
		return errors.New("max_nesting_depth must be >= 0")
	}
	return nil
}

func checkWaitStep(step pipelineStepRequest) error {
	if step.EventKey == "" {
		return errors.New("wait_for_event steps require event_key")
	}
	if len(step.EventKey) > maxEventKeyLength {
		return errors.New("event_key must be at most 512 characters")
	}
	if strings.HasPrefix(step.EventKey, domain.SpawnAwaitEventKeyPrefix) {
		return errors.New("event_key: " + serverEventKeyReason)
	}
	return nil
}

func checkSleepStep(step pipelineStepRequest) error {
	if step.SleepDurationSecs <= 0 {
		return errors.New("sleep steps require sleep_duration_secs > 0")
	}
	if step.SleepDurationSecs > domain.MaxSleepDurationSecs {
		return fmt.Errorf("sleep_duration_secs must be <= %d", domain.MaxSleepDurationSecs)
	}
	return nil
}

func validatePipelineStepDependencies(step pipelineStepRequest, knownRefs map[string]bool) error {
	for _, dep := range step.DependsOn {
		if dep == "" {
			return errors.New("depends_on cannot contain empty values")
		}
		if dep == step.StepRef {
			return errors.New("step cannot depend on itself")
		}
		if !knownRefs[dep] {
			return fmt.Errorf("step %q depends on unknown step %q", step.StepRef, dep)
		}
	}
	return nil
}

func isValidPipelineStepType(stepType domain.PipelineStepType) bool {
	switch stepType {
	case domain.PipelineStepTypeJob,
		domain.PipelineStepTypeApproval,
		domain.PipelineStepTypeSubPipeline,
		domain.PipelineStepTypeWaitForEvent,
		domain.PipelineStepTypeSleep:
		return true
	default:
		return false
	}
}

func validatePipelineConfig(cronExpr, cronTimezone string, maxParallelSteps int) error {
	if maxParallelSteps < 0 {
		return errors.New("max_parallel_steps must be >= 0")
	}
	if cronExpr == "" {
		return nil
	}
	if err := domain.CheckCron(cronExpr, cronTimezone); err != nil {
		if errors.Is(err, domain.ErrCronTimezone) {
			return fmt.Errorf("cron_timezone: %w", err)
		}
		return fmt.Errorf("cron: %w", err)
	}
	if err := checkScheduleInterval(cronExpr); err != nil {
		return fmt.Errorf("cron: %w", err)
	}
	return nil
}
