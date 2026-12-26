package pipelines

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/samber/lo"

	"strait/internal/domain"
	storepkg "strait/internal/store"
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
	// Payload is checked to be JSON and nothing more: no condition reads it.
	Payload json.RawMessage `json:"payload,omitempty"`
	Mode    SimulationMode  `json:"mode"`
	// FailureInjection names the steps that fail, with the error of each.
	FailureInjection map[string]string `json:"failure_injection,omitempty"`

	// MaxParallelSteps and UndoOnFailure are those of the pipeline.
	MaxParallelSteps int  `json:"-"`
	UndoOnFailure    bool `json:"-"`
	// Typical is how long past runs took for each step. A step it does not have
	// takes its expected duration.
	Typical map[string]time.Duration `json:"-"`
	// Outcome decides how a step that starts ends. Nil ends each one as completed.
	Outcome func(ctx context.Context, step *domain.PipelineStep) StepOutcome `json:"-"`
}

// StepOutcome is how a simulated step ends.
type StepOutcome struct {
	Took   time.Duration
	Output json.RawMessage
	// Error is set for a step that fails.
	Error string
}

// SimulationResult is the output of a pipeline simulation.
type SimulationResult struct {
	// Status is how the run would end.
	Status            domain.PipelineRunStatus `json:"status"`
	ExecutionPlan     []SimulatedStep          `json:"plan"`
	DAG               SimulationDAG            `json:"dag"`
	EstimatedDuration int                      `json:"estimated_duration_secs"`
	EstimatedCost     int64                    `json:"estimated_cost_microusd"`
	ConditionResults  map[string]bool          `json:"condition_results,omitempty"`
	FailurePaths      []SimulatedStep          `json:"failure_paths,omitempty"`
	// UndoOrder lists the steps the undo would take back, in its order.
	UndoOrder []string       `json:"undo_order,omitempty"`
	Mode      SimulationMode `json:"mode"`

	took    time.Duration
	outputs map[string]json.RawMessage
}

// SimulatedStep is one step of the trace.
type SimulatedStep struct {
	StepRef  string               `json:"step_ref"`
	StepType string               `json:"step_type"`
	Status   domain.StepRunStatus `json:"status"`
	// Order is the place in which the run decided about the step, from 1.
	Order             int      `json:"order"`
	ParallelGroup     int      `json:"parallel_group"`
	DependsOn         []string `json:"depends_on,omitempty"`
	StartsAtMs        int64    `json:"starts_at_ms"`
	EndsAtMs          int64    `json:"ends_at_ms"`
	EstimatedDuration int      `json:"estimated_duration_secs"`
	EstimatedCost     int64    `json:"estimated_cost_microusd,omitempty"`
	ConditionMet      *bool    `json:"condition_met,omitempty"`
	// Error is why the step fails.
	Error string `json:"error,omitempty"`
	// WouldCompensate says that the undo of the run takes the step back.
	WouldCompensate   bool   `json:"would_undo,omitempty"`
	CompensationJobID string `json:"undo_job_id,omitempty"`
}

// UnmarshalJSON also reads a step of a simulation that was saved with the old names.
func (s *SimulatedStep) UnmarshalJSON(data []byte) error {
	type current SimulatedStep
	saved := struct {
		*current

		OldWould bool   `json:"would_compensate"`
		OldJob   string `json:"compensation_job_id"`
	}{current: (*current)(s)}
	if err := json.Unmarshal(data, &saved); err != nil {
		return err
	}
	s.WouldCompensate = s.WouldCompensate || saved.OldWould
	s.CompensationJobID = cmp.Or(s.CompensationJobID, saved.OldJob)
	return nil
}

// ReadSimulation reads the result of a simulation that was saved, also one that has the old name of plan.
func ReadSimulation(result json.RawMessage) (*SimulationResult, error) {
	var saved struct {
		SimulationResult

		Old []SimulatedStep `json:"execution_plan"`
	}
	if err := json.Unmarshal(result, &saved); err != nil {
		return nil, fmt.Errorf("read a saved simulation: %w", err)
	}
	if saved.ExecutionPlan == nil {
		saved.ExecutionPlan = saved.Old
	}
	return &saved.SimulationResult, nil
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

// maxSimulatedStep bounds the time of one step, so that no sum of them overflows.
const maxSimulatedStep = 366 * 24 * time.Hour

// SimulatePipeline plays a run of the steps in memory, on a clock of its own. What
// starts, what is held back or skipped, what a failure does and what an undo takes
// back are decided by the functions the engine decides with. It stores and calls
// nothing.
func SimulatePipeline(
	ctx context.Context,
	steps []domain.PipelineStep,
	req *SimulateRequest,
	costEstimates map[string]int64,
) (*SimulationResult, error) {
	if req == nil {
		return nil, errors.New("simulation request is nil")
	}
	if err := ValidateDAG(steps); err != nil {
		return nil, err
	}
	sim := newSimulation(steps, req)
	if err := sim.play(ctx); err != nil {
		return nil, err
	}
	return sim.result(costEstimates), nil
}

// simulation is a pipeline run in memory.
type simulation struct {
	req  *SimulateRequest
	wc   *wfCtx
	runs []domain.PipelineStepRun
	// byRef and statuses are the step runs and their statuses by step ref.
	byRef    map[string]*domain.PipelineStepRun
	statuses map[string]domain.StepRunStatus
	clock    time.Duration
	running  []simulatedEnd
	failed   []string
	trace    []SimulatedStep
	traced   map[string]int
	outputs  map[string]json.RawMessage
}

// simulatedEnd is the end of a running step.
type simulatedEnd struct {
	ref     string
	at      time.Duration
	outcome StepOutcome
}

func newSimulation(steps []domain.PipelineStep, req *SimulateRequest) *simulation {
	d := newDefinition(steps)
	sim := &simulation{
		req: req,
		wc: &wfCtx{
			run: &domain.PipelineRun{
				Status: domain.WfStatusRunning, MaxParallelSteps: req.MaxParallelSteps,
			},
			steps: d.steps, stepByRef: d.stepByRef, stepIndex: d.stepIndex, dependents: d.dependents,
		},
		runs:     initialPipelineStepRuns("", steps),
		byRef:    make(map[string]*domain.PipelineStepRun, len(steps)),
		statuses: make(map[string]domain.StepRunStatus, len(steps)),
		traced:   make(map[string]int, len(steps)),
		outputs:  make(map[string]json.RawMessage),
	}
	sortStepRuns(sim.runs)
	for i := range sim.runs {
		sim.byRef[sim.runs[i].StepRef] = &sim.runs[i]
		sim.statuses[sim.runs[i].StepRef] = sim.runs[i].Status
	}
	return sim
}

// play starts the first steps and ends one step at a time until the run is final.
func (s *simulation) play(ctx context.Context) error {
	if err := s.startReady(ctx); err != nil {
		return err
	}
	for len(s.running) > 0 {
		if err := ctx.Err(); err != nil {
			return fmt.Errorf("simulation stopped: %w", err)
		}
		next := s.running[0]
		s.running = s.running[1:]
		s.clock = next.at
		if next.outcome.Error != "" {
			if s.fail(next) {
				return nil
			}
		} else {
			s.outputs[next.ref] = next.outcome.Output
			s.finish(next.ref, domain.StepCompleted)
		}
		if err := s.startReady(ctx); err != nil {
			return err
		}
	}
	if stuck, ok := lo.Find(s.runs, func(sr domain.PipelineStepRun) bool { return !sr.Status.IsTerminal() }); ok {
		return fmt.Errorf("step %s never becomes ready", stuck.StepRef)
	}
	s.wc.run.Status = lo.Ternary(hasBlockingFailedStep(s.wc.steps, s.failed), domain.WfStatusFailed, domain.WfStatusCompleted)
	return nil
}

// fail ends a step as failed and applies its failure policy. It reports whether the
// run ended with it.
func (s *simulation) fail(end simulatedEnd) bool {
	s.failed = append(s.failed, end.ref)
	s.finish(end.ref, domain.StepFailed)
	s.trace[s.traced[end.ref]].Error = end.outcome.Error
	switch s.wc.stepByRef[end.ref].OnFailure {
	case domain.Continue:
	case domain.SkipDependents:
		for _, ref := range descendants(s.wc.dependents, end.ref) {
			if sr := s.byRef[ref]; sr != nil && !sr.Status.IsTerminal() && sr.Status != domain.StepRunning {
				s.settle(sr, domain.StepSkipped)
			}
		}
	default:
		s.wc.run.Status = domain.WfStatusFailed
		for i := range s.runs {
			if !s.runs[i].Status.IsTerminal() {
				s.settle(&s.runs[i], domain.StepCanceled)
			}
		}
		return true
	}
	return false
}

// finish ends a step and counts it toward its dependents.
func (s *simulation) finish(ref string, status domain.StepRunStatus) {
	if sr := s.byRef[ref]; sr != nil {
		s.settle(sr, status)
	}
	for _, dependent := range s.wc.countedBy(ref, status) {
		if sr := s.byRef[dependent]; sr != nil {
			sr.DepsCompleted = min(sr.DepsRequired, sr.DepsCompleted+1)
		}
	}
}

// settle gives a step its final status in the trace.
func (s *simulation) settle(sr *domain.PipelineStepRun, status domain.StepRunStatus) {
	sr.Status = status
	s.statuses[sr.StepRef] = status
	s.traceOf(sr.StepRef).Status = status
	s.traceOf(sr.StepRef).EndsAtMs = s.clock.Milliseconds()
}

// traceOf is the step in the trace, added at its end the first time.
func (s *simulation) traceOf(ref string) *SimulatedStep {
	at, ok := s.traced[ref]
	if !ok {
		step := s.wc.stepByRef[ref]
		at = len(s.trace)
		s.traced[ref] = at
		s.trace = append(s.trace, SimulatedStep{
			StepRef: ref, StepType: simulatedType(&step), Order: at + 1, DependsOn: step.DependsOn,
			CompensationJobID: step.CompensationJobID, StartsAtMs: s.clock.Milliseconds(),
		})
	}
	return &s.trace[at]
}

// startReady starts every ready step the limits and the conditions allow, and again
// after a condition skipped some, because a skipped step counts for its dependents.
func (s *simulation) startReady(ctx context.Context) error {
	for {
		limits := newStepLimits(s.wc, lo.Map(s.running, func(end simulatedEnd, _ int) string { return end.ref }))
		var skipped []string
		for i := range s.runs {
			skips, err := s.startOne(ctx, &s.runs[i], limits)
			if err != nil {
				return err
			}
			if skips {
				skipped = append(skipped, s.runs[i].StepRef)
			}
		}
		if len(skipped) == 0 {
			return nil
		}
		for _, ref := range skipped {
			s.finish(ref, domain.StepSkipped)
		}
	}
}

// startOne starts the step if it is ready, has room and its condition holds, and
// reports whether the condition skipped it. Its dependents hear of a skip once the
// round is over, as in the engine.
func (s *simulation) startOne(ctx context.Context, sr *domain.PipelineStepRun, limits *stepLimits) (skipped bool, err error) {
	if sr.Status.IsTerminal() || sr.Status == domain.StepRunning || sr.DepsCompleted < sr.DepsRequired {
		return false, nil
	}
	step := s.wc.stepByRef[sr.StepRef]
	if held, _ := limits.blocked(&step); held != "" {
		return false, nil
	}
	allowed, err := s.allowed(&step)
	if err != nil {
		return false, err
	}
	if !allowed {
		s.settle(sr, domain.StepSkipped)
		return true, nil
	}
	s.start(ctx, sr, &step)
	limits.add(&step)
	return false, nil
}

// allowed evaluates the condition of a step and puts the answer in the trace.
func (s *simulation) allowed(step *domain.PipelineStep) (bool, error) {
	allowed, err := EvaluateCondition(step.Condition, s.statuses)
	if err != nil {
		return false, fmt.Errorf("evaluate condition for step %s: %w", step.StepRef, err)
	}
	if len(step.Condition) > 0 {
		s.traceOf(step.StepRef).ConditionMet = &allowed
	}
	return allowed, nil
}

func (s *simulation) start(ctx context.Context, sr *domain.PipelineStepRun, step *domain.PipelineStep) {
	sr.Status = domain.StepRunning
	s.statuses[step.StepRef] = domain.StepRunning
	outcome := StepOutcome{Took: simulatedDuration(step, s.req.Typical)}
	if message, ok := s.req.FailureInjection[step.StepRef]; ok {
		outcome.Error = lo.CoalesceOrEmpty(message, "injected failure")
	} else if s.req.Outcome != nil {
		outcome = s.req.Outcome(ctx, step)
	}
	end := simulatedEnd{ref: step.StepRef, at: s.clock + min(max(outcome.Took, 0), maxSimulatedStep), outcome: outcome}
	s.traceOf(step.StepRef).EstimatedDuration = int((end.at - s.clock) / time.Second)
	at, _ := slices.BinarySearchFunc(s.running, end, func(a, b simulatedEnd) int {
		return cmp.Or(cmp.Compare(a.at, b.at), cmp.Compare(a.ref, b.ref))
	})
	s.running = slices.Insert(s.running, at, end)
}

// simulatedDuration is how long a step takes: what a sleep says, what past runs
// took, or what the definition expects.
func simulatedDuration(step *domain.PipelineStep, typical map[string]time.Duration) time.Duration {
	if step.StepType == domain.PipelineStepTypeSleep {
		return clampedSeconds(lo.Ternary(step.SleepDurationSecs > 0, step.SleepDurationSecs, domain.DefaultSleepDurationSecs))
	}
	return stepDuration(step, typical)
}

func simulatedType(step *domain.PipelineStep) string {
	return lo.CoalesceOrEmpty(string(step.StepType), string(domain.PipelineStepTypeJob))
}

// undoPlan is what the undo of the simulated run takes back.
func (s *simulation) undoPlan() *UndoPlan {
	if s.wc.run.Status != domain.WfStatusFailed || !s.req.UndoOnFailure {
		return &UndoPlan{}
	}
	work := lo.Map(s.trace, func(one SimulatedStep, _ int) storepkg.UndoStepWork {
		left := storepkg.UndoStepWork{StepRef: one.StepRef, Status: one.Status, Started: s.startedInTrace(one)}
		if one.Status == domain.StepFailed {
			left.State, left.FailureReason = domain.RunStateFailed, domain.FailureReasonJobError
		}
		return left
	})
	return NewUndoPlan(s.wc.run, s.wc.steps, work)
}

// startedInTrace reports whether the step had started. One that a failure canceled
// while it ran is still among the running ones.
func (s *simulation) startedInTrace(one SimulatedStep) bool {
	return one.Status == domain.StepCompleted || one.Status == domain.StepFailed ||
		slices.ContainsFunc(s.running, func(end simulatedEnd) bool { return end.ref == one.StepRef })
}

func (s *simulation) result(costEstimates map[string]int64) *SimulationResult {
	groups := parallelGroups(s.wc.steps)
	result := &SimulationResult{
		Status: s.wc.run.Status, ExecutionPlan: s.trace, DAG: buildSimulationDAG(s.wc.steps, groups),
		EstimatedDuration: int(s.clock / time.Second), Mode: s.req.Mode, took: s.clock, outputs: s.outputs,
	}
	undo := s.undoPlan().Steps
	for i := range undo {
		result.UndoOrder = append(result.UndoOrder, undo[i].StepRef)
		s.traceOf(undo[i].StepRef).WouldCompensate = true
	}
	for i := range s.trace {
		one := &s.trace[i]
		one.ParallelGroup = groups[s.wc.stepIndex[one.StepRef]]
		if s.startedInTrace(*one) {
			one.EstimatedCost = costEstimates[s.wc.stepByRef[one.StepRef].JobID]
			result.EstimatedCost += one.EstimatedCost
		}
		if one.ConditionMet != nil {
			if result.ConditionResults == nil {
				result.ConditionResults = make(map[string]bool)
			}
			result.ConditionResults[one.StepRef] = *one.ConditionMet
		}
		if one.Status == domain.StepFailed {
			result.FailurePaths = append(result.FailurePaths, *one)
		}
	}
	return result
}

// parallelGroups is how many steps come before each step on its longest path.
func parallelGroups(steps []domain.PipelineStep) []int {
	g := newStepGraph(steps)
	groups := make([]int, len(steps))
	for _, i := range g.topoOrder() {
		for _, child := range g.children(i) {
			groups[child] = max(groups[child], groups[i]+1)
		}
	}
	return groups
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
		dag.Nodes[i] = DAGNode{
			ID:       s.StepRef,
			StepRef:  s.StepRef,
			StepType: simulatedType(s),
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

	if len(req.FailureInjection) > 0 && req.Mode != SimModeFailureInjection {
		return fmt.Errorf("failure_injection needs the mode %s", SimModeFailureInjection)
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

// SharedSimulation is what a share of a simulation shows: the shape of the run and how
// it goes. It leaves out the errors that were injected, the costs and the ids of jobs.
type SharedSimulation struct {
	Mode              SimulationMode           `json:"mode"`
	Status            domain.PipelineRunStatus `json:"status"`
	ExecutionPlan     []SharedStep             `json:"plan"`
	DAG               SimulationDAG            `json:"dag"`
	EstimatedDuration int                      `json:"estimated_duration_secs"`
	ConditionResults  map[string]bool          `json:"condition_results,omitempty"`
	UndoOrder         []string                 `json:"undo_order,omitempty"`
}

// SharedStep is one step of a shared simulation.
type SharedStep struct {
	StepRef       string               `json:"step_ref"`
	StepType      string               `json:"step_type"`
	Status        domain.StepRunStatus `json:"status"`
	Order         int                  `json:"order"`
	ParallelGroup int                  `json:"parallel_group"`
	DependsOn     []string             `json:"depends_on,omitempty"`
	StartsAtMs    int64                `json:"starts_at_ms"`
	EndsAtMs      int64                `json:"ends_at_ms"`
}

// Shared returns what a share of the simulation shows.
func (r *SimulationResult) Shared() SharedSimulation {
	return SharedSimulation{
		Mode: r.Mode, Status: r.Status, DAG: r.DAG, EstimatedDuration: r.EstimatedDuration,
		ConditionResults: r.ConditionResults, UndoOrder: r.UndoOrder,
		ExecutionPlan: lo.Map(r.ExecutionPlan, func(step SimulatedStep, _ int) SharedStep {
			return SharedStep{
				StepRef: step.StepRef, StepType: step.StepType, Status: step.Status, Order: step.Order, ParallelGroup: step.ParallelGroup,
				DependsOn: step.DependsOn, StartsAtMs: step.StartsAtMs, EndsAtMs: step.EndsAtMs,
			}
		}),
	}
}
