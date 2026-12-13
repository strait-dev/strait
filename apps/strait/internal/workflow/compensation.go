package workflow

import (
	"encoding/json"
	"errors"
	"fmt"
	"slices"

	"github.com/samber/lo"

	"strait/internal/domain"
)

// CompensationPlan describes the compensation actions needed for a failed workflow run.
type CompensationPlan struct {
	WorkflowRunID string
	// Steps to compensate in order (reverse topological by default).
	Steps []CompensationStep
}

// CompensationStep describes a single step that needs compensation.
type CompensationStep struct {
	StepRef           string
	StepRunID         string
	CompensationJobID string
	TimeoutSecs       int
	OriginalOutput    json.RawMessage
}

// BuildCompensationPlan creates a plan for compensating completed steps in reverse
// topological order. Only steps that completed successfully AND have a compensation
// job configured are included.
func BuildCompensationPlan(
	workflowRunID string,
	steps []domain.WorkflowStep,
	stepRuns []domain.WorkflowStepRun,
) (*CompensationPlan, error) {
	if len(steps) == 0 || len(stepRuns) == 0 {
		return nil, nil //nolint:nilnil // A nil plan means there is nothing to compensate.
	}

	runByRef := make(map[string]*domain.WorkflowStepRun, len(stepRuns))
	for i := range stepRuns {
		runByRef[stepRuns[i].StepRef] = &stepRuns[i]
	}

	plan := &CompensationPlan{WorkflowRunID: workflowRunID}
	for _, i := range slices.Backward(undoOrder(steps)) {
		step := &steps[i]
		stepRun, ok := runByRef[step.StepRef]
		if step.CompensationJobID == "" || !ok || stepRun.Status != domain.StepCompleted {
			continue
		}
		plan.Steps = append(plan.Steps, CompensationStep{
			StepRef:           step.StepRef,
			StepRunID:         stepRun.ID,
			CompensationJobID: step.CompensationJobID,
			TimeoutSecs:       step.CompensationTimeoutSecs,
			OriginalOutput:    stepRun.Output,
		})
	}
	if len(plan.Steps) == 0 {
		return nil, nil //nolint:nilnil // A nil plan means there is nothing to compensate.
	}
	return plan, nil
}

// undoOrder is the order compensation runs backwards: the definition's own order when it lists
// every dependency first, and the topological order otherwise.
func undoOrder(steps []domain.WorkflowStep) []int {
	g := newStepGraph(steps)
	if g.listedAfterDependencies() {
		return lo.Range(len(steps))
	}
	return g.topoOrder()
}

// ValidateCompensationRequest checks that a workflow run is eligible for compensation.
func ValidateCompensationRequest(run *domain.WorkflowRun) error {
	if run == nil {
		return errors.New("workflow run is nil")
	}

	switch run.Status {
	case domain.WfStatusFailed, domain.WfStatusTimedOut:
		return nil // eligible for compensation
	case domain.WfStatusCompensating:
		return fmt.Errorf("workflow run %s is already compensating", run.ID)
	case domain.WfStatusCompensated:
		return fmt.Errorf("workflow run %s is already compensated", run.ID)
	case domain.WfStatusCompensationFailed:
		return fmt.Errorf("workflow run %s compensation already failed", run.ID)
	default:
		return fmt.Errorf("workflow run %s has status %s, only failed or timed_out runs can be compensated", run.ID, run.Status)
	}
}
