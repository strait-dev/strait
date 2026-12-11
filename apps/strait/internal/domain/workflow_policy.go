package domain

import (
	"fmt"
	"slices"
	"strings"
)

// CheckSteps reports the first way a workflow with these steps breaks the
// policy. A nil policy allows everything. Defining, triggering and chaining to a
// workflow all apply it.
func (p *WorkflowPolicy) CheckSteps(steps []WorkflowStep) error {
	if p == nil {
		return nil
	}
	if err := p.checkFanOut(steps); err != nil {
		return err
	}
	if err := p.checkDepth(steps); err != nil {
		return err
	}
	if err := p.checkStepTypes(steps); err != nil {
		return err
	}
	return p.checkDeployApproval(steps)
}

func (p *WorkflowPolicy) checkFanOut(steps []WorkflowStep) error {
	if p.MaxFanOut <= 0 {
		return nil
	}
	fanOutByRef := make(map[string]int, len(steps))
	for i := range steps {
		for _, dep := range steps[i].DependsOn {
			fanOutByRef[dep]++
		}
	}
	for ref, fanOut := range fanOutByRef {
		if fanOut > p.MaxFanOut {
			return fmt.Errorf("%w: step %s fan-out %d exceeds max_fan_out %d", ErrWorkflowPolicyViolation, ref, fanOut, p.MaxFanOut)
		}
	}
	return nil
}

func (p *WorkflowPolicy) checkDepth(steps []WorkflowStep) error {
	if p.MaxDepth <= 0 {
		return nil
	}
	stepByRef := make(map[string]WorkflowStep, len(steps))
	for i := range steps {
		stepByRef[steps[i].StepRef] = steps[i]
	}
	memo := make(map[string]int, len(steps))
	visiting := make(map[string]bool, len(steps))

	maxDepth := 0
	for i := range steps {
		depth, err := policyStepDepth(steps[i].StepRef, stepByRef, memo, visiting)
		if err != nil {
			return fmt.Errorf("%w: %w", ErrWorkflowPolicyViolation, err)
		}
		maxDepth = max(maxDepth, depth)
	}
	if maxDepth > p.MaxDepth {
		return fmt.Errorf("%w: workflow depth %d exceeds max_depth %d", ErrWorkflowPolicyViolation, maxDepth, p.MaxDepth)
	}
	return nil
}

func policyStepDepth(ref string, stepByRef map[string]WorkflowStep, memo map[string]int, visiting map[string]bool) (int, error) {
	if depth, ok := memo[ref]; ok {
		return depth, nil
	}
	if visiting[ref] {
		return 0, fmt.Errorf("cycle detected at step_ref %q", ref)
	}
	step, ok := stepByRef[ref]
	if !ok {
		return 0, nil
	}

	visiting[ref] = true
	maxParentDepth := 0
	for _, dep := range step.DependsOn {
		depDepth, err := policyStepDepth(dep, stepByRef, memo, visiting)
		if err != nil {
			return 0, err
		}
		maxParentDepth = max(maxParentDepth, depDepth)
	}
	visiting[ref] = false
	memo[ref] = maxParentDepth + 1
	return memo[ref], nil
}

func (p *WorkflowPolicy) checkStepTypes(steps []WorkflowStep) error {
	if len(p.ForbiddenStepTypes) == 0 {
		return nil
	}
	forbidden := make(map[string]struct{}, len(p.ForbiddenStepTypes))
	for _, stepType := range p.ForbiddenStepTypes {
		forbidden[strings.ToLower(strings.TrimSpace(stepType))] = struct{}{}
	}
	for i := range steps {
		step := &steps[i]
		stepType := step.StepType.OrJob()
		if _, blocked := forbidden[strings.ToLower(string(stepType))]; blocked {
			return fmt.Errorf("%w: step %s uses forbidden step_type %s", ErrWorkflowPolicyViolation, step.StepRef, stepType)
		}
	}
	return nil
}

// A step is deploy-like when it runs a job and its ref names a deploy or a
// release.
func (p *WorkflowPolicy) checkDeployApproval(steps []WorkflowStep) error {
	if !p.RequireApprovalForDeploy {
		return nil
	}
	hasApproval := slices.ContainsFunc(steps, func(step WorkflowStep) bool {
		return step.StepType == WorkflowStepTypeApproval
	})
	hasDeployLikeStep := slices.ContainsFunc(steps, func(step WorkflowStep) bool {
		if step.StepType.OrJob() != WorkflowStepTypeJob {
			return false
		}
		ref := strings.ToLower(step.StepRef)
		return strings.Contains(ref, "deploy") || strings.Contains(ref, "release")
	})
	if hasDeployLikeStep && !hasApproval {
		return fmt.Errorf("%w: approval step is required for deploy-like workflows", ErrWorkflowPolicyViolation)
	}
	return nil
}

// OrJob returns the type of a step, which is a job step when none is named.
func (t WorkflowStepType) OrJob() WorkflowStepType {
	if t == "" {
		return WorkflowStepTypeJob
	}
	return t
}
