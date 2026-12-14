package pipelines

import (
	"encoding/json"
	"errors"
	"fmt"

	"strait/internal/domain"
)

// SimulationMode defines the type of simulation.
type SimulationMode string

const (
	// SimModeDryRun plans the run from the definition alone: nothing is called
	// and nothing is injected.
	SimModeDryRun SimulationMode = "dry_run"
	// SimModeSandbox is an alias of SimModeDryRun. It produces the same plan,
	// graph, duration, and cost and only reports its own mode name.
	SimModeSandbox SimulationMode = "sandbox"
	// SimModeFailureInjection plans the run and applies the requested step
	// failures to report the failure paths.
	SimModeFailureInjection SimulationMode = "failure_injection"
)

// SimulateRequest is the input for a pipeline simulation.
type SimulateRequest struct {
	PipelineID       string            `json:"pipeline_id"`
	Payload          json.RawMessage   `json:"payload,omitempty"`
	Mode             SimulationMode    `json:"mode"`
	FailureInjection map[string]string `json:"failure_injection,omitempty"` // step_ref -> error message
}

// SimulationResult is the output of a pipeline simulation.
type SimulationResult struct {
	ExecutionPlan     []SimulatedStep `json:"execution_plan"`
	DAG               SimulationDAG   `json:"dag"`
	EstimatedDuration int             `json:"estimated_duration_secs"`
	EstimatedCost     int64           `json:"estimated_cost_microusd"`
	ConditionResults  map[string]bool `json:"condition_results,omitempty"`
	FailurePaths      []SimulatedStep `json:"failure_paths,omitempty"`
	Mode              SimulationMode  `json:"mode"`
}

// SimulatedStep represents a step in the simulation execution plan.
type SimulatedStep struct {
	StepRef           string          `json:"step_ref"`
	StepType          string          `json:"step_type"`
	Order             int             `json:"order"`
	ParallelGroup     int             `json:"parallel_group"`
	DependsOn         []string        `json:"depends_on,omitempty"`
	EstimatedDuration int             `json:"estimated_duration_secs"`
	EstimatedCost     int64           `json:"estimated_cost_microusd,omitempty"`
	ConditionMet      *bool           `json:"condition_met,omitempty"`
	InjectedFailure   string          `json:"injected_failure,omitempty"`
	WouldCompensate   bool            `json:"would_compensate,omitempty"`
	CompensationJobID string          `json:"compensation_job_id,omitempty"`
	Payload           json.RawMessage `json:"payload,omitempty"`
}

// SimulationDAG contains the DAG structure for visualization.
type SimulationDAG struct {
	Nodes []DAGNode `json:"nodes"`
	Edges []DAGEdge `json:"edges"`
}

// DAGNode represents a node in the DAG visualization.
type DAGNode struct {
	ID       string `json:"id"`
	StepRef  string `json:"step_ref"`
	StepType string `json:"step_type"`
	Group    int    `json:"parallel_group"`
}

// DAGEdge represents a dependency edge in the DAG.
type DAGEdge struct {
	From string `json:"from"`
	To   string `json:"to"`
}

// SimulatePipeline performs a dry-run simulation of a pipeline.
func SimulatePipeline(
	steps []domain.PipelineStep,
	req *SimulateRequest,
	costEstimates map[string]int64,
) (*SimulationResult, error) {
	if req == nil {
		return nil, errors.New("simulation request is nil")
	}
	if len(steps) == 0 {
		return nil, errors.New("pipeline has no steps")
	}

	graph := newStepGraph(steps)
	order := graph.topoOrder()

	// Assign parallel groups and calculate critical-path duration in one
	// dependency pass over the topological order.
	groups, totalDuration := calculateSimulationTimings(steps, order, graph.index)

	// Build execution plan.
	plan := make([]SimulatedStep, 0, len(order))
	var failurePaths []SimulatedStep
	var conditionResults map[string]bool
	var totalCost int64

	for i, stepIdx := range order {
		step := &steps[stepIdx]
		simStep := simulateStep(step, i+1, groups[stepIdx], costEstimates)
		totalCost += simStep.EstimatedCost

		if simStep.ConditionMet != nil {
			if conditionResults == nil {
				conditionResults = make(map[string]bool)
			}
			conditionResults[step.StepRef] = *simStep.ConditionMet
		}

		if errMsg, injected := req.FailureInjection[step.StepRef]; injected {
			simStep.InjectedFailure = errMsg
			failurePaths = append(failurePaths, simStep)
		}

		plan = append(plan, simStep)
	}

	// Build DAG.
	dag := buildSimulationDAG(steps, groups)

	return &SimulationResult{
		ExecutionPlan:     plan,
		DAG:               dag,
		EstimatedDuration: totalDuration,
		EstimatedCost:     totalCost,
		ConditionResults:  conditionResults,
		FailurePaths:      failurePaths,
		Mode:              req.Mode,
	}, nil
}

// simulateStep plans one step at its place in the order.
func simulateStep(step *domain.PipelineStep, order, group int, costEstimates map[string]int64) SimulatedStep {
	simStep := SimulatedStep{
		StepRef:           step.StepRef,
		StepType:          string(step.StepType),
		Order:             order,
		ParallelGroup:     group,
		DependsOn:         step.DependsOn,
		EstimatedDuration: step.ExpectedDurationSecs,
	}

	if simStep.StepType == "" {
		simStep.StepType = string(domain.PipelineStepTypeJob)
	}

	if step.JobID != "" {
		simStep.EstimatedCost = costEstimates[step.JobID]
	}

	// A dry run assumes every condition passes.
	if len(step.Condition) > 0 {
		met := true
		simStep.ConditionMet = &met
	}

	if step.CompensationJobID != "" {
		simStep.WouldCompensate = true
		simStep.CompensationJobID = step.CompensationJobID
	}
	return simStep
}

func calculateSimulationTimings(
	steps []domain.PipelineStep,
	order []int,
	stepIndex map[string]int,
) (depthGroups []int, longestSecs int) {
	groups := make([]int, len(steps))
	durationByStep := make([]int, len(steps))
	maxDuration := 0
	for _, stepIdx := range order {
		step := &steps[stepIdx]
		maxParentDepth := -1
		parentDuration := 0
		for _, dep := range step.DependsOn {
			depIdx, ok := stepIndex[dep]
			if !ok {
				continue
			}
			if groups[depIdx] > maxParentDepth {
				maxParentDepth = groups[depIdx]
			}
			if durationByStep[depIdx] > parentDuration {
				parentDuration = durationByStep[depIdx]
			}
		}

		groups[stepIdx] = maxParentDepth + 1
		durationByStep[stepIdx] = parentDuration + step.ExpectedDurationSecs
		if durationByStep[stepIdx] > maxDuration {
			maxDuration = durationByStep[stepIdx]
		}
	}

	return groups, maxDuration
}

func buildSimulationDAG(steps []domain.PipelineStep, groups []int) SimulationDAG {
	edgeCount := 0
	for i := range steps {
		s := &steps[i]
		edgeCount += len(s.DependsOn)
	}
	dag := SimulationDAG{
		Nodes: make([]DAGNode, len(steps)),
		Edges: make([]DAGEdge, 0, edgeCount),
	}

	for i := range steps {
		s := &steps[i]
		stepType := string(s.StepType)
		if stepType == "" {
			stepType = string(domain.PipelineStepTypeJob)
		}
		dag.Nodes[i] = DAGNode{
			ID:       s.StepRef,
			StepRef:  s.StepRef,
			StepType: stepType,
			Group:    groups[i],
		}
		for _, dep := range s.DependsOn {
			dag.Edges = append(dag.Edges, DAGEdge{From: dep, To: s.StepRef})
		}
	}

	return dag
}

// ValidateSimulateRequest checks that a simulation request is valid.
func ValidateSimulateRequest(req *SimulateRequest, steps []domain.PipelineStep) error {
	if req == nil {
		return errors.New("request is nil")
	}

	switch req.Mode {
	case SimModeDryRun, SimModeSandbox, SimModeFailureInjection:
	default:
		return fmt.Errorf("invalid simulation mode: %s", req.Mode)
	}

	return checkInjectedSteps(req.FailureInjection, steps)
}

// checkInjectedSteps refuses a failure injected into a step that does not exist.
func checkInjectedSteps(injection map[string]string, steps []domain.PipelineStep) error {
	if len(injection) == 0 {
		return nil
	}
	if len(injection) == 1 {
		for ref := range injection {
			if !stepRefExists(steps, ref) {
				return unknownInjectionError(ref)
			}
		}
		return nil
	}

	stepRefs := make(map[string]struct{}, len(steps))
	for i := range steps {
		stepRefs[steps[i].StepRef] = struct{}{}
	}
	for ref := range injection {
		if _, ok := stepRefs[ref]; !ok {
			return unknownInjectionError(ref)
		}
	}

	return nil
}

func unknownInjectionError(ref string) error {
	return fmt.Errorf("failure injection references unknown step: %s", ref)
}
