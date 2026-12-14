package api

import (
	"context"
	"errors"
	"fmt"

	"github.com/danielgtaylor/huma/v2"

	"strait/internal/domain"
	"strait/internal/eventfilter"
	"strait/internal/store"
	"strait/internal/workflow"
)

func workflowStepsFromRequests(stepReqs []workflowStepRequest) []domain.WorkflowStep {
	steps := make([]domain.WorkflowStep, 0, len(stepReqs))
	for i := range stepReqs {
		stepReq := &stepReqs[i]
		steps = append(steps, domain.WorkflowStep{
			JobID:                   stepReq.JobID,
			StepRef:                 stepReq.StepRef,
			DependsOn:               stepReq.DependsOn,
			Condition:               stepReq.Condition,
			OnFailure:               stepReq.OnFailure,
			Payload:                 stepReq.Payload,
			StepType:                stepReq.StepType,
			ApprovalTimeoutSecs:     stepReq.ApprovalTimeoutSecs,
			ApprovalApprovers:       stepReq.ApprovalApprovers,
			RetryMaxAttempts:        stepReq.RetryMaxAttempts,
			RetryBackoff:            stepReq.RetryBackoff,
			RetryInitialDelaySecs:   stepReq.RetryInitialDelaySecs,
			RetryMaxDelaySecs:       stepReq.RetryMaxDelaySecs,
			TimeoutSecsOverride:     stepReq.TimeoutSecsOverride,
			OutputTransform:         stepReq.OutputTransform,
			SubWorkflowID:           stepReq.SubWorkflowID,
			MaxNestingDepth:         stepReq.MaxNestingDepth,
			EventKey:                stepReq.EventKey,
			EventTimeoutSecs:        stepReq.EventTimeoutSecs,
			EventNotifyURL:          stepReq.EventNotifyURL,
			EventFilterExpr:         stepReq.EventFilterExpr,
			EventEmitKey:            stepReq.EventEmitKey,
			SleepDurationSecs:       stepReq.SleepDurationSecs,
			ConcurrencyKey:          stepReq.ConcurrencyKey,
			ResourceClass:           stepReq.ResourceClass,
			ExpectedDurationSecs:    stepReq.ExpectedDurationSecs,
			StageNotifications:      stepReq.StageNotifications,
			CompensationJobID:       stepReq.CompensationJobID,
			CompensationTimeoutSecs: stepReq.CompensationTimeoutSecs,
		})
	}
	return steps
}

// validateWorkflowStepProjectReferences holds every job and sub-workflow of the
// steps to the workflow's project. Its errors name their status.
func (s *Server) validateWorkflowStepProjectReferences(ctx context.Context, projectID string, steps []workflowStepRequest) error {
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
		if err := s.checkStepSubWorkflow(ctx, projectID, *step); err != nil {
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
		return internalError("failed to check the jobs of the workflow", fmt.Errorf("get job of step %s: %w", stepRef, err))
	}
	if job != nil && job.ProjectID != projectID {
		return huma.Error400BadRequest(fmt.Sprintf("step %s references job outside workflow project", stepRef))
	}
	return nil
}

func (s *Server) checkStepSubWorkflow(ctx context.Context, projectID string, step workflowStepRequest) error {
	if step.SubWorkflowID == "" {
		return nil
	}
	wf, err := s.tenantWorkflow(ctx, step.SubWorkflowID)
	if errors.Is(err, store.ErrWorkflowNotFound) {
		return huma.Error400BadRequest(fmt.Sprintf("step %s references unknown sub_workflow %s", step.StepRef, step.SubWorkflowID))
	}
	if err != nil {
		return internalError("failed to check the sub-workflows of the workflow", fmt.Errorf("get sub_workflow of step %s: %w", step.StepRef, err))
	}
	if wf != nil && wf.ProjectID != projectID {
		return huma.Error400BadRequest(fmt.Sprintf("step %s references sub_workflow outside workflow project", step.StepRef))
	}
	return nil
}

func (s *Server) validateWorkflowPolicy(ctx context.Context, projectID string, steps []domain.WorkflowStep) error {
	scope, err := store.NewProjectScope(projectID)
	if err != nil {
		return fmt.Errorf("load workflow policy: %w", err)
	}
	policy, err := s.workflowStore().GetWorkflowPolicyByProjectScoped(ctx, scope)
	if err != nil {
		return fmt.Errorf("load workflow policy: %w", err)
	}
	return policy.CheckSteps(steps)
}

// workflowPolicyError answers a failed validateWorkflowPolicy: status with the
// rule a definition breaks, and a server error when the policy could not be read.
func workflowPolicyError(err error, status int) error {
	if errors.Is(err, domain.ErrWorkflowPolicyViolation) {
		return huma.NewError(status, err.Error())
	}
	return internalError("failed to check the workflow policy", err)
}

const maxWorkflowSteps = 1000

// maxStepRetryAttempts is the bound of max_attempts on a job and on a trigger,
// which a step's retry_max_attempts replaces for its runs.
const maxStepRetryAttempts = 100

func (s *Server) validateWorkflowSteps(ctx context.Context, steps []workflowStepRequest) error {
	if len(steps) > maxWorkflowSteps {
		return fmt.Errorf("workflow cannot have more than %d steps", maxWorkflowSteps)
	}

	knownRefs, err := workflowStepRefs(steps)
	if err != nil {
		return err
	}
	for i := range steps {
		step := &steps[i]
		if err := s.validateWorkflowStepFields(ctx, *step, knownRefs); err != nil {
			return err
		}
	}
	if !workflow.Acyclic(workflowStepsFromRequests(steps)) {
		return errors.New("workflow has circular dependencies")
	}
	return nil
}

func workflowStepRefs(steps []workflowStepRequest) (map[string]bool, error) {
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

// validateWorkflowStepEventFilter refuses a filter that cannot be read, and one
// on a step that waits for no event, where it would be ignored.
func validateWorkflowStepEventFilter(step workflowStepRequest, stepType domain.WorkflowStepType) error {
	if len(step.EventFilterExpr) == 0 {
		return nil
	}
	if stepType != domain.WorkflowStepTypeWaitForEvent {
		return fmt.Errorf("step %s: event_filter_expr is only allowed on a wait_for_event step", step.StepRef)
	}
	if err := eventfilter.Validate(step.EventFilterExpr); err != nil {
		return fmt.Errorf("step %s has invalid event_filter_expr: %w", step.StepRef, err)
	}
	return nil
}

const maxStepConcurrencyKeyLength = 128

func (s *Server) validateWorkflowStepFields(ctx context.Context, step workflowStepRequest, knownRefs map[string]bool) error {
	stepType := step.StepType.OrJob()
	if !isValidWorkflowStepType(stepType) {
		return fmt.Errorf("step %s has invalid step_type %q", step.StepRef, stepType)
	}
	if err := validateWorkflowStepTypeFields(step, stepType); err != nil {
		return err
	}
	if step.EventNotifyURL != "" {
		if err := s.validateWebhookURL(ctx, step.EventNotifyURL); err != nil {
			return fmt.Errorf("step %s has invalid event_notify_url: %w", step.StepRef, err)
		}
	}
	if err := validateWorkflowStepEventFilter(step, stepType); err != nil {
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
	return validateWorkflowStepDependencies(step, knownRefs)
}

func isValidResourceClass(resourceClass string) bool {
	switch resourceClass {
	case "", "small", "medium", "large":
		return true
	default:
		return false
	}
}

func validateWorkflowStepTypeFields(step workflowStepRequest, stepType domain.WorkflowStepType) error {
	switch stepType {
	case domain.WorkflowStepTypeJob:
		if step.JobID == "" {
			return errors.New("job steps require job_id")
		}
	case domain.WorkflowStepTypeApproval:
		return checkApprovalStep(step)
	case domain.WorkflowStepTypeSubWorkflow:
		return checkSubWorkflowStep(step)
	case domain.WorkflowStepTypeWaitForEvent:
		return checkWaitStep(step)
	case domain.WorkflowStepTypeSleep:
		return checkSleepStep(step)
	}
	return nil
}

func checkApprovalStep(step workflowStepRequest) error {
	if len(step.ApprovalApprovers) == 0 {
		return errors.New("approval steps require approval_approvers")
	}
	if step.ApprovalTimeoutSecs < 0 {
		return errors.New("approval_timeout_secs must be >= 0")
	}
	return nil
}

func checkSubWorkflowStep(step workflowStepRequest) error {
	if step.SubWorkflowID == "" {
		return errors.New("sub_workflow steps require sub_workflow_id")
	}
	if step.JobID != "" {
		return errors.New("sub_workflow steps must not have job_id")
	}
	if step.MaxNestingDepth < 0 {
		return errors.New("max_nesting_depth must be >= 0")
	}
	return nil
}

func checkWaitStep(step workflowStepRequest) error {
	if step.EventKey == "" {
		return errors.New("wait_for_event steps require event_key")
	}
	if len(step.EventKey) > maxEventKeyLength {
		return errors.New("event_key must be at most 512 characters")
	}
	return nil
}

func checkSleepStep(step workflowStepRequest) error {
	if step.SleepDurationSecs <= 0 {
		return errors.New("sleep steps require sleep_duration_secs > 0")
	}
	if step.SleepDurationSecs > domain.MaxSleepDurationSecs {
		return fmt.Errorf("sleep_duration_secs must be <= %d", domain.MaxSleepDurationSecs)
	}
	return nil
}

func validateWorkflowStepDependencies(step workflowStepRequest, knownRefs map[string]bool) error {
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

func isValidWorkflowStepType(stepType domain.WorkflowStepType) bool {
	switch stepType {
	case domain.WorkflowStepTypeJob,
		domain.WorkflowStepTypeApproval,
		domain.WorkflowStepTypeSubWorkflow,
		domain.WorkflowStepTypeWaitForEvent,
		domain.WorkflowStepTypeSleep:
		return true
	default:
		return false
	}
}

func validateWorkflowConfig(cronExpr, cronTimezone string, maxParallelSteps int) error {
	if maxParallelSteps < 0 {
		return errors.New("max_parallel_steps must be >= 0")
	}
	if cronExpr == "" {
		return nil
	}
	if err := domain.CheckCron(cronExpr, cronTimezone); err != nil {
		return err
	}
	return checkScheduleInterval(cronExpr)
}
