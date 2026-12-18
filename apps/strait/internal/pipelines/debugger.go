package pipelines

import (
	"encoding/json"
	"errors"
	"slices"
	"time"

	"strait/internal/domain"
)

// DebugView represents the full debug data for a pipeline run.
type DebugView struct {
	PipelineRunID string          `json:"pipeline_run_id"`
	PipelineID    string          `json:"pipeline_id"`
	Status        string          `json:"status"`
	StartedAt     *time.Time      `json:"started_at,omitempty"`
	FinishedAt    *time.Time      `json:"finished_at,omitempty"`
	TotalDuration int64           `json:"total_duration_ms"`
	TotalCost     int64           `json:"total_cost_microusd"`
	Steps         []DebugStep     `json:"steps"`
	DataFlow      []DataFlowEdge  `json:"data_flow"`
	Error         string          `json:"error,omitempty"`
	Payload       json.RawMessage `json:"payload,omitempty"`
	// ExpectedCompletionAt is when a running run should end, when that is known.
	ExpectedCompletionAt *time.Time `json:"expected_completion_at,omitempty"`
}

// DebugStep represents a single step in the debug timeline.
type DebugStep struct {
	StepRef   string          `json:"step_ref"`
	StepRunID string          `json:"step_run_id"`
	StepType  string          `json:"step_type"`
	Status    string          `json:"status"`
	JobRunID  string          `json:"job_run_id,omitempty"`
	Input     json.RawMessage `json:"input,omitempty"`
	Output    json.RawMessage `json:"output,omitempty"`
	// OutputRef is set in place of Output when the output is in object storage.
	OutputRef  *domain.ValueRef `json:"output_ref,omitempty"`
	Error      string           `json:"error,omitempty"`
	StartedAt  *time.Time       `json:"started_at,omitempty"`
	FinishedAt *time.Time       `json:"finished_at,omitempty"`
	Duration   int64            `json:"duration_ms"`
	Cost       int64            `json:"cost_microusd,omitempty"`
	Attempt    int              `json:"attempt"`
	DependsOn  []string         `json:"depends_on,omitempty"`
	// Decisions say why the engine started, held back or skipped the step, oldest first.
	Decisions []DebugDecision `json:"decisions,omitempty"`
}

// DebugDecision is one decision of the engine about a step.
type DebugDecision struct {
	Type        string          `json:"type"`
	Decision    string          `json:"decision"`
	Explanation string          `json:"explanation,omitempty"`
	Details     json.RawMessage `json:"details,omitempty"`
	At          time.Time       `json:"at"`
}

// DataFlowEdge represents data flowing between steps.
type DataFlowEdge struct {
	FromStepRef string `json:"from_step_ref"`
	ToStepRef   string `json:"to_step_ref"`
	DataSize    int    `json:"data_size_bytes,omitempty"`
}

// RunComparison represents a diff between two pipeline runs.
type RunComparison struct {
	RunA       string           `json:"run_a"`
	RunB       string           `json:"run_b"`
	StatusDiff *StringDiff      `json:"status_diff,omitempty"`
	StepDiffs  []StepComparison `json:"step_diffs"`
}

// StringDiff represents a difference in a string value.
type StringDiff struct {
	A string `json:"a"`
	B string `json:"b"`
}

// StepComparison represents the diff for a single step between two runs.
type StepComparison struct {
	StepRef    string      `json:"step_ref"`
	StatusDiff *StringDiff `json:"status_diff,omitempty"`
	DurationA  int64       `json:"duration_ms_a"`
	DurationB  int64       `json:"duration_ms_b"`
	OnlyInA    bool        `json:"only_in_a,omitempty"`
	OnlyInB    bool        `json:"only_in_b,omitempty"`
}

// BuildDebugView assembles a debug view from pipeline run data and step runs. The
// decisions come newest first, as the store lists them, and one about a step run that is
// not among stepRuns is left out: the caller may not see it.
func BuildDebugView(
	wfRun *domain.PipelineRun,
	steps []domain.PipelineStep,
	stepRuns []domain.PipelineStepRun,
	decisions []domain.PipelineStepDecision,
	stepCosts map[string]int64,
) (*DebugView, error) {
	if wfRun == nil {
		return nil, errors.New("pipeline run is nil")
	}

	stepMap := make(map[string]*domain.PipelineStep, len(steps))
	dataFlowCap := 0
	for i := range steps {
		stepMap[steps[i].StepRef] = &steps[i]
		dataFlowCap += len(steps[i].DependsOn)
	}

	decided := make(map[string][]DebugDecision)
	for i := range slices.Backward(decisions) {
		d := &decisions[i]
		decided[d.StepRunID] = append(decided[d.StepRunID], DebugDecision{
			Type: d.DecisionType, Decision: d.Decision, Explanation: d.Explanation, Details: d.Details, At: d.CreatedAt,
		})
	}
	view := newDebugView(wfRun, len(stepRuns), dataFlowCap)
	for i := range stepRuns {
		sr := &stepRuns[i]
		ds := newDebugStep(sr, stepMap[sr.StepRef])
		ds.Cost, ds.Decisions = stepCosts[sr.ID], decided[sr.ID]
		view.TotalCost += ds.Cost
		view.Steps = append(view.Steps, ds)
	}
	if dataFlowCap > 0 {
		appendDataFlow(view, stepRuns, stepMap)
	}

	return view, nil
}

// newDebugView describes the pipeline run, with no steps yet.
func newDebugView(wfRun *domain.PipelineRun, stepCount, edgeCount int) *DebugView {
	view := &DebugView{
		PipelineRunID: wfRun.ID,
		PipelineID:    wfRun.PipelineID,
		Status:        string(wfRun.Status),
		StartedAt:     wfRun.StartedAt,
		FinishedAt:    wfRun.FinishedAt,
		Error:         wfRun.Error,
		Payload:       wfRun.Payload,
		Steps:         make([]DebugStep, 0, stepCount),
		DataFlow:      make([]DataFlowEdge, 0, edgeCount),
	}

	if wfRun.StartedAt != nil && wfRun.FinishedAt != nil {
		view.TotalDuration = wfRun.FinishedAt.Sub(*wfRun.StartedAt).Milliseconds()
	}
	return view
}

// newDebugStep describes one step run. step is nil when the definition no
// longer names it.
func newDebugStep(sr *domain.PipelineStepRun, step *domain.PipelineStep) DebugStep {
	ds := DebugStep{
		StepRef:    sr.StepRef,
		StepRunID:  sr.ID,
		Status:     string(sr.Status),
		JobRunID:   sr.JobRunID,
		Output:     sr.Output,
		OutputRef:  sr.OutputRef,
		Error:      sr.Error,
		StartedAt:  sr.StartedAt,
		FinishedAt: sr.FinishedAt,
		Attempt:    sr.Attempt,
	}

	if step != nil {
		ds.StepType = string(step.StepType)
		ds.DependsOn = step.DependsOn
		if ds.StepType == "" {
			ds.StepType = string(domain.PipelineStepTypeJob)
		}
	}

	if sr.StartedAt != nil && sr.FinishedAt != nil {
		ds.Duration = sr.FinishedAt.Sub(*sr.StartedAt).Milliseconds()
	}
	return ds
}

// appendDataFlow adds an edge for each dependency of each step run.
func appendDataFlow(view *DebugView, stepRuns []domain.PipelineStepRun, stepMap map[string]*domain.PipelineStep) {
	var outputSizeByRef map[string]int
	for i := range stepRuns {
		sr := &stepRuns[i]
		size := len(sr.Output)
		if sr.OutputRef != nil {
			size = int(sr.OutputRef.Size)
		}
		if size > 0 {
			if outputSizeByRef == nil {
				outputSizeByRef = make(map[string]int, len(stepRuns))
			}
			outputSizeByRef[sr.StepRef] = size
		}
	}

	for i := range stepRuns {
		sr := &stepRuns[i]
		step := stepMap[sr.StepRef]
		if step == nil {
			continue
		}
		for _, dep := range step.DependsOn {
			edge := DataFlowEdge{
				FromStepRef: dep,
				ToStepRef:   sr.StepRef,
			}
			edge.DataSize = outputSizeByRef[dep]
			view.DataFlow = append(view.DataFlow, edge)
		}
	}
}

// CompareRuns creates a diff between two pipeline runs.
func CompareRuns(
	runA *domain.PipelineRun, stepsA []domain.PipelineStepRun,
	runB *domain.PipelineRun, stepsB []domain.PipelineStepRun,
) *RunComparison {
	comp := &RunComparison{
		RunA:      runA.ID,
		RunB:      runB.ID,
		StepDiffs: make([]StepComparison, 0),
	}

	if runA.Status != runB.Status {
		comp.StatusDiff = &StringDiff{A: string(runA.Status), B: string(runB.Status)}
	}

	if sameStepOrder(stepsA, stepsB) {
		for i := range stepsA {
			appendStepComparisonDiff(comp, &stepsA[i], &stepsB[i])
		}
		return comp
	}

	// The count can pass len(stepsB) when A repeats a ref, so only equality
	// means that no step of B is left over.
	if matchedB := compareByStepRef(comp, stepsA, stepsB); matchedB != len(stepsB) {
		appendOnlyInB(comp, stepsA, stepsB)
	}
	return comp
}

// sameStepOrder reports whether both runs list the same steps in one order.
func sameStepOrder(stepsA, stepsB []domain.PipelineStepRun) bool {
	if len(stepsA) != len(stepsB) {
		return false
	}
	for i := range stepsA {
		if stepsA[i].StepRef != stepsB[i].StepRef {
			return false
		}
	}
	return true
}

// compareByStepRef compares each step of A with the step of B that has its ref,
// and returns how many it found in B.
func compareByStepRef(comp *RunComparison, stepsA, stepsB []domain.PipelineStepRun) int {
	stepsBMap := make(map[string]*domain.PipelineStepRun, len(stepsB))
	for i := range stepsB {
		stepsBMap[stepsB[i].StepRef] = &stepsB[i]
	}

	matchedB := 0
	for i := range stepsA {
		a := &stepsA[i]
		b, inB := stepsBMap[a.StepRef]

		sc := StepComparison{StepRef: a.StepRef}
		if !inB {
			sc.OnlyInA = true
			sc.DurationA = stepDurationMS(a)
			comp.StepDiffs = append(comp.StepDiffs, sc)
			continue
		}
		matchedB++

		appendStepComparisonDiff(comp, a, b)
	}
	return matchedB
}

func appendOnlyInB(comp *RunComparison, stepsA, stepsB []domain.PipelineStepRun) {
	stepsAMap := make(map[string]struct{}, len(stepsA))
	for i := range stepsA {
		stepsAMap[stepsA[i].StepRef] = struct{}{}
	}
	for i := range stepsB {
		b := &stepsB[i]
		if _, ok := stepsAMap[b.StepRef]; ok {
			continue
		}
		comp.StepDiffs = append(comp.StepDiffs, StepComparison{
			StepRef:   b.StepRef,
			OnlyInB:   true,
			DurationB: stepDurationMS(b),
		})
	}
}

func appendStepComparisonDiff(comp *RunComparison, a, b *domain.PipelineStepRun) {
	sc := StepComparison{
		StepRef:   a.StepRef,
		DurationA: stepDurationMS(a),
		DurationB: stepDurationMS(b),
	}
	if string(a.Status) != string(b.Status) {
		sc.StatusDiff = &StringDiff{A: string(a.Status), B: string(b.Status)}
	}
	if sc.StatusDiff != nil || sc.DurationA != sc.DurationB {
		comp.StepDiffs = append(comp.StepDiffs, sc)
	}
}

func stepDurationMS(sr *domain.PipelineStepRun) int64 {
	if sr == nil || sr.StartedAt == nil || sr.FinishedAt == nil {
		return 0
	}
	return sr.FinishedAt.Sub(*sr.StartedAt).Milliseconds()
}
