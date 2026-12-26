package pipelines

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/samber/lo"

	"strait/internal/crashpoint"
	"strait/internal/domain"
	storepkg "strait/internal/store"
)

// maxStepRunsListed bounds one read of the step runs of a pipeline run.
const maxStepRunsListed = 10000

// finishedStep is a step whose end a transition records and counts.
type finishedStep struct {
	wc *wfCtx
	// step carries the final status with its output and error.
	step domain.PipelineStepRun
	// from is the status the database holds. It equals step.Status when the end
	// is already written and only needs counting.
	from domain.StepRunStatus
	// outputFrom is who the step takes step.OutputRef from, when this transition writes it.
	outputFrom storepkg.ValueOwner
	// counted runs after the commit when this transition counted the step.
	counted func(context.Context)
}

// finishSteps records finished steps and advances their pipeline runs: it counts
// each step toward its dependents once, applies the failure policy, starts what
// became ready and closes runs with nothing left. The caller holds the runs'
// locks. A step that ends without a start, skipped by its condition or failed because
// it cannot start, is finished in the next round.
func (s *StepCallback) finishSteps(ctx context.Context, finished []finishedStep) error {
	for len(finished) > 0 {
		ended, err := s.finishRound(ctx, finished)
		if err != nil {
			return err
		}
		finished = ended
	}
	return nil
}

//nolint:cyclop,gocognit,gocyclo,maintidx // One round records, counts and settles ended steps in one transaction; the order is the durability contract.
func (s *StepCallback) finishRound(ctx context.Context, finished []finishedStep) ([]finishedStep, error) {
	resolutions := make([]storepkg.StepResolution, len(finished))
	var order []*wfCtx
	byRun := make(map[string][]*finishedStep, 1)
	for i := range finished {
		f := &finished[i]
		resolutions[i] = f.resolution()
		if resolutions[i].OutputRef != nil {
			s.values.readThrough(f.step.ID, f.outputFrom)
		}
		if _, ok := byRun[f.step.PipelineRunID]; !ok {
			order = append(order, f.wc)
		}
		byRun[f.step.PipelineRunID] = append(byRun[f.step.PipelineRunID], f)
	}

	advances, err := s.store.ResolveStepRuns(ctx, resolutions)
	if err != nil {
		return nil, fmt.Errorf("resolve step runs: %w", err)
	}

	var jobs []jobStepStart
	var unstarted []finishedStep
	var closing []*wfCtx
	for _, wc := range order {
		advance := advances[wc.run.ID]
		if advance == nil || len(advance.Resolved) == 0 {
			continue
		}
		open, failed, err := s.applyFinished(ctx, wc, byRun[wc.run.ID], advance)
		if err != nil {
			return nil, err
		}
		if failed {
			continue
		}
		var ended []finishedStep
		if !pipelineProgressionShouldStop(wc.run) {
			ended, err = s.startReady(ctx, wc, readyAfter(advance, byRun[wc.run.ID]), &jobs)
			if err != nil {
				return nil, err
			}
		}
		unstarted = append(unstarted, ended...)
		if !open && len(ended) == 0 {
			closing = append(closing, wc)
		}
	}

	if len(jobs) > 0 {
		crashpoint.Hit(crashpoint.PipelineBeforeStartReady)
	}
	if err := s.engine.startJobSteps(ctx, jobs); err != nil {
		return nil, fmt.Errorf("start ready steps: %w", err)
	}
	closing, err = s.completeFinishedRuns(ctx, closing)
	if err != nil {
		return nil, err
	}
	for _, wc := range closing {
		if err := s.checkPipelineCompletion(ctx, wc.run.ID, wc); err != nil {
			return nil, err
		}
	}
	return unstarted, nil
}

// completeFinishedRuns completes the runs that have nothing left to do, a project at a time, and
// returns the others for checkPipelineCompletion: a run whose steps failed, a child run and a run
// that moved on its own are decided the way a single run is. A single run takes this path when the
// statement is sure to complete it, so that one that is not costs no statement more.
//
//nolint:gocognit // Finalizes pipeline runs inside the transition; it stays whole with the checks that fence it.
func (s *StepCallback) completeFinishedRuns(ctx context.Context, closing []*wfCtx) ([]*wfCtx, error) {
	if len(closing) == 0 || len(closing) == 1 && !closing[0].endsCompleted() {
		return closing, nil
	}
	var projects []string
	byProject := make(map[string][]*wfCtx, 1)
	for _, wc := range closing {
		if _, seen := byProject[wc.run.ProjectID]; !seen {
			projects = append(projects, wc.run.ProjectID)
		}
		byProject[wc.run.ProjectID] = append(byProject[wc.run.ProjectID], wc)
	}

	now := time.Now()
	var rest []*wfCtx
	for _, projectID := range projects {
		scope, err := projectScopeOf(projectID)
		if err != nil {
			return nil, err
		}
		group := byProject[projectID]
		held := make([]storepkg.PipelineRunHeld, len(group))
		for i, wc := range group {
			held[i] = storepkg.PipelineRunHeld{ID: wc.run.ID, Status: wc.run.Status}
		}
		completed, err := s.store.CompleteFinishedPipelineRuns(ctx, scope, held, now)
		if err != nil {
			return nil, fmt.Errorf("complete finished pipeline runs: %w", err)
		}
		done := lo.Keyify(completed)
		for _, wc := range group {
			if _, ok := done[wc.run.ID]; !ok {
				rest = append(rest, wc)
				continue
			}
			wc.run.Status = domain.WfStatusCompleted
			wc.run.FinishedAt = &now
			s.after(ctx, func(ctx context.Context) { recordPipelineActiveRunDelta(ctx, -1) })
		}
	}
	return rest, nil
}

// endsCompleted reports whether the run can only complete once no step of it is open: it is at work,
// tells no parent, and every step that could have failed would have ended it.
func (wc *wfCtx) endsCompleted() bool {
	return !wc.run.Status.IsTerminal() && wc.run.ParentPipelineRunID == "" &&
		lo.EveryBy(wc.steps, func(step domain.PipelineStep) bool {
			return step.OnFailure != domain.Continue && step.OnFailure != domain.SkipDependents
		})
}

// applyFinished records the steps this transition counted and applies the
// failure policy of the failed and the canceled ones. It reports whether the run still has an
// open step and whether a failure ended it.
func (s *StepCallback) applyFinished(
	ctx context.Context,
	wc *wfCtx,
	finished []*finishedStep,
	advance *storepkg.StepAdvance,
) (open, failed bool, err error) {
	counted := lo.Keyify(advance.Resolved)
	open = advance.Open
	for _, f := range finished {
		if _, ok := counted[f.step.ID]; !ok {
			continue
		}
		s.recordFinished(ctx, f)
		if err := s.emitEvent(ctx, wc, f); err != nil {
			return false, false, err
		}
		if !endedBadly(f.step.Status) {
			continue
		}
		policy, err := s.applyFailurePolicy(ctx, wc, f)
		if err != nil {
			return false, false, err
		}
		open = open && policy != domain.SkipDependents
		failed = failed || (policy != domain.SkipDependents && policy != domain.Continue)
	}
	return open, failed, nil
}

// endedBadly reports whether a step that ended with status did not do its work, so that its failure
// policy says how the run goes on. A step of a run that goes on is canceled only with its own job run.
func endedBadly(status domain.StepRunStatus) bool {
	return status == domain.StepFailed || status == domain.StepCanceled
}

// applyFailurePolicy does to the run what the failed or canceled step f asks for, and returns the policy.
func (s *StepCallback) applyFailurePolicy(ctx context.Context, wc *wfCtx, f *finishedStep) (domain.FailurePolicy, error) {
	step, ok := wc.stepByRef[f.step.StepRef]
	if !ok {
		return "", fmt.Errorf("step definition not found for %s", f.step.StepRef)
	}
	switch step.OnFailure {
	case domain.Continue:
	case domain.SkipDependents:
		if err := s.skipDependentSteps(ctx, wc.run.ID, wc, f.step.StepRef); err != nil {
			return "", fmt.Errorf("process failed step %s: skip dependents: %w", f.step.StepRef, err)
		}
	default:
		if err := s.failPipelineAndCancel(ctx, wc.run, &f.step); err != nil {
			return "", fmt.Errorf("process failed step %s: %w", f.step.StepRef, err)
		}
	}
	return step.OnFailure, nil
}

func (f *finishedStep) resolution() storepkg.StepResolution {
	resolution := storepkg.StepResolution{
		PipelineRunID: f.step.PipelineRunID,
		StepRunID:     f.step.ID,
		StepRef:       f.step.StepRef,
		From:          f.from,
		Status:        f.step.Status,
		Dependents:    f.wc.countedBy(f.step.StepRef, f.step.Status),
	}
	if f.from != f.step.Status {
		resolution.Output = f.step.Output
		resolution.OutputRef, resolution.OutputFrom = f.step.OutputRef, f.outputFrom
		resolution.Error = f.step.Error
		resolution.FinishedAt = f.step.FinishedAt
	}
	return resolution
}

// countedBy returns the step refs whose dependency count includes a step that
// ended with status. A failed or canceled step counts only under the continue
// policy.
func (wc *wfCtx) countedBy(stepRef string, status domain.StepRunStatus) []string {
	switch status {
	case domain.StepCompleted, domain.StepSkipped:
	case domain.StepFailed, domain.StepCanceled:
		if wc.stepByRef[stepRef].OnFailure != domain.Continue {
			return nil
		}
	default:
		return nil
	}
	if wc.dependents == nil {
		wc.dependents = dependentsByRef(wc.steps)
	}
	return wc.dependents[stepRef]
}

func (s *StepCallback) recordFinished(ctx context.Context, f *finishedStep) {
	if f.from != f.step.Status {
		from, step, kind := f.from, f.step, pipelineStepKind(f.wc, &f.step)
		finishedAt := time.Now()
		if step.FinishedAt != nil {
			finishedAt = *step.FinishedAt
		}
		s.after(ctx, func(ctx context.Context) {
			recordPipelineStepTransition(ctx, string(from), string(step.Status))
			recordPipelineStepDuration(ctx, kind, pipelineStepOutcome(step.Status), step.StartedAt, finishedAt)
		})
	}
	if f.counted != nil {
		s.after(ctx, f.counted)
	}
}

// readySteps is what startReady chooses from.
type readySteps struct {
	// candidates have every dependency counted and have not started.
	candidates []domain.PipelineStepRun
	// held marks the candidates an earlier transition already held back, so
	// their waiting is not recorded again.
	held map[string]struct{}
	// running are the step refs running now.
	running []string
	// outputs of finished steps already in hand, by step ref.
	outputs map[string]storepkg.StepOutput
	// statuses of the run's steps, read when a condition needs them.
	statuses map[string]domain.StepRunStatus
	// holdAsWaiting moves a pending step a limit holds back to waiting. A run's
	// first steps are stored pending.
	holdAsWaiting bool
	// again marks a fresh look at steps that were ready before.
	again bool
}

func readyAfter(advance *storepkg.StepAdvance, finished []*finishedStep) readySteps {
	ready := readySteps{
		candidates: append(append([]domain.PipelineStepRun(nil), advance.Ready...), advance.Held...),
		held:       make(map[string]struct{}, len(advance.Held)),
		running:    advance.Running,
		outputs:    make(map[string]storepkg.StepOutput, len(finished)),
	}
	for i := range advance.Held {
		ready.held[advance.Held[i].ID] = struct{}{}
	}
	for _, f := range finished {
		ready.outputs[f.step.StepRef] = storepkg.StepOutput{StepRunID: f.step.ID, Inline: f.step.Output, Ref: f.step.OutputRef}
	}
	sortStepRuns(ready.candidates)
	return ready
}

// stepLimits counts the running steps against the run's parallelism limits.
type stepLimits struct {
	maxParallel      int
	running          int
	byConcurrencyKey map[string]int
	byResourceClass  map[string]int
}

func newStepLimits(wc *wfCtx, running []string) *stepLimits {
	limits := &stepLimits{
		maxParallel:      wc.run.MaxParallelSteps,
		byConcurrencyKey: make(map[string]int),
		byResourceClass:  make(map[string]int),
	}
	for _, ref := range running {
		if step, ok := wc.stepByRef[ref]; ok {
			limits.add(&step)
		} else {
			limits.running++
		}
	}
	return limits
}

func (l *stepLimits) add(step *domain.PipelineStep) {
	l.running++
	if step.ConcurrencyKey != "" {
		l.byConcurrencyKey[step.ConcurrencyKey]++
	}
	l.byResourceClass[effectiveResourceClass(step.ResourceClass)]++
}

// blocked returns the decision that holds step back, or two empty strings.
func (l *stepLimits) blocked(step *domain.PipelineStep) (decisionType, explanation string) {
	switch {
	case l.maxParallel > 0 && l.running >= l.maxParallel:
		return "scheduler", "blocked by max_parallel_steps"
	case step.ConcurrencyKey != "" && l.byConcurrencyKey[step.ConcurrencyKey] > 0:
		return "concurrency", "blocked by concurrency_key"
	case !hasResourceClassCapacity(l.byResourceClass, step.ResourceClass):
		return "resource", "blocked by resource_class quota"
	default:
		return "", ""
	}
}

// startReady starts the candidates the run's limits and conditions allow, adding
// plain job steps to jobs. It returns the steps that ended without a start, which the
// caller finishes: a condition skipped them, or their definition or data made them fail.
//
//nolint:cyclop,gocognit,gocyclo,maintidx // Claims and starts ready steps in one transition; the checks stay beside the writes they fence.
func (s *StepCallback) startReady(ctx context.Context, wc *wfCtx, ready readySteps, jobs *[]jobStepStart) ([]finishedStep, error) {
	var ended []finishedStep
	failed := func(stepRun domain.PipelineStepRun, cause error) error {
		end, err := s.failUnstarted(ctx, wc, stepRun, cause)
		if err != nil {
			return err
		}
		ended = append(ended, end)
		if ready.statuses != nil {
			ready.statuses[stepRun.StepRef] = domain.StepFailed
		}
		return nil
	}
	limits := newStepLimits(wc, ready.running)
	for i := range ready.candidates {
		stepRun := ready.candidates[i]
		if stepRun.Status.IsTerminal() || stepRun.Status == domain.StepRunning || stepRun.DepsCompleted < stepRun.DepsRequired {
			continue
		}
		// A waiting step with a start time is waiting for its approval, event or
		// timer, not for a slot.
		if stepRun.Status == domain.StepWaiting && stepRun.StartedAt != nil {
			continue
		}
		step, ok := wc.stepByRef[stepRun.StepRef]
		if !ok {
			return nil, fmt.Errorf("step definition not found for %s", stepRun.StepRef)
		}
		if decisionType, explanation := limits.blocked(&step); decisionType != "" {
			if _, held := ready.held[stepRun.ID]; !held {
				s.recordDecision(ctx, &stepRun, decisionType, "wait", explanation, nil)
			}
			if ready.holdAsWaiting {
				if err := s.holdPending(ctx, wc, &stepRun); err != nil {
					return nil, err
				}
			}
			continue
		}

		allowed, err := s.conditionAllows(ctx, wc, &step, &ready)
		if isUnstartable(err) {
			if err := failed(stepRun, err); err != nil {
				return nil, err
			}
			continue
		}
		if err != nil {
			return nil, err
		}
		if !allowed {
			s.recordDecision(ctx, &stepRun, "condition", "skip", "condition evaluated to false", step.Condition)
			now := time.Now()
			from := stepRun.Status
			stepRun.Status = domain.StepSkipped
			stepRun.FinishedAt = &now
			ended = append(ended, finishedStep{wc: wc, step: stepRun, from: from})
			if ready.statuses != nil {
				ready.statuses[stepRun.StepRef] = domain.StepSkipped
			}
			continue
		}

		parentOutputs, err := s.parentOutputs(ctx, wc, &step, &ready)
		if err != nil {
			return nil, err
		}
		if s.values.wanted() != nil {
			// The other steps of the round ask for their values too, so that one load brings them all.
			continue
		}
		created := stepRun
		running, err := s.engine.startOrCollect(ctx, &stepRun, &step, wc.run, parentOutputs, jobs)
		switch {
		case err == nil:
		case isUnstartable(err):
			if err := failed(stepRun, err); err != nil {
				return nil, err
			}
			continue
		case errors.Is(err, domain.ErrPipelineRunLimit):
			if err := s.waitForChild(ctx, wc, &stepRun, &ready, waitChildRoom, err); err != nil {
				return nil, err
			}
		case errors.Is(err, errProjectSuspended):
			if err := s.waitForChild(ctx, wc, &stepRun, &ready, waitProjectActive, err); err != nil {
				return nil, err
			}
		default:
			return nil, fmt.Errorf("start runnable step %s: %w", step.StepRef, err)
		}
		if running {
			limits.add(&step)
			s.after(ctx, func(ctx context.Context) {
				s.recordStepWaitDuration(ctx, created)
				recordStepQueueDuration(ctx, created.CreatedAt)
			})
		}
		if ready.statuses != nil {
			ready.statuses[stepRun.StepRef] = lo.Ternary(running, domain.StepRunning, stepRun.Status)
		}
	}
	if err := s.values.wanted(); err != nil {
		return nil, err
	}
	return ended, nil
}

func (s *StepCallback) conditionAllows(ctx context.Context, wc *wfCtx, step *domain.PipelineStep, ready *readySteps) (bool, error) {
	if len(step.Condition) == 0 {
		return true, nil
	}
	if ready.statuses == nil {
		scope, err := wc.scope()
		if err != nil {
			return false, err
		}
		statuses, err := s.store.ListStepRunStatusesByPipelineRunScoped(ctx, scope, wc.run.ID)
		if err != nil {
			return false, fmt.Errorf("list step run statuses by pipeline run: %w", err)
		}
		ready.statuses = statuses
	}
	allowed, err := EvaluateCondition(step.Condition, ready.statuses)
	if err != nil {
		return false, unstartable(fmt.Errorf("evaluate condition for step %s: %w", step.StepRef, err))
	}
	return allowed, nil
}

// parentOutputs is the object of the outputs of step's dependencies. The outputs
// of the steps that just finished are in hand, so a chain reads none. A large output that has to be
// loaded first is noted in s.values and left out.
//
//nolint:gocognit // Reads under the project scope of the transition that starts the steps; it stays whole.
func (s *StepCallback) parentOutputs(ctx context.Context, wc *wfCtx, step *domain.PipelineStep, ready *readySteps) (json.RawMessage, error) {
	if len(step.DependsOn) == 0 {
		return nil, nil
	}
	if ready.outputs == nil {
		ready.outputs = make(map[string]storepkg.StepOutput, len(step.DependsOn))
	}
	if !lo.EveryBy(step.DependsOn, func(ref string) bool { _, ok := ready.outputs[ref]; return ok }) {
		scope, scopeErr := wc.scope()
		if scopeErr != nil {
			return nil, scopeErr
		}
		fetched, err := s.prefetchStepOutputs(ctx, scope, wc.run.ID, ready.candidates, wc.stepByRef)
		if err != nil {
			return nil, err
		}
		for i := range ready.candidates {
			candidate := &ready.candidates[i]
			for _, ref := range wc.stepByRef[candidate.StepRef].DependsOn {
				if _, ok := ready.outputs[ref]; !ok {
					ready.outputs[ref] = fetched[ref]
				}
			}
		}
	}
	return s.collectOutputs(wc, step, ready.outputs)
}

// collectOutputs is the object of the outputs of step's dependencies that are in hand.
func (s *StepCallback) collectOutputs(wc *wfCtx, step *domain.PipelineStep, known map[string]storepkg.StepOutput) (json.RawMessage, error) {
	outputs := make(map[string]json.RawMessage, len(step.DependsOn))
	for _, ref := range step.DependsOn {
		output := known[ref]
		data, _, err := s.values.output(wc.run.ProjectID, output.StepRunID, output.Inline, output.Ref)
		if err != nil {
			return nil, fmt.Errorf("read output of step %s: %w", ref, err)
		}
		if len(data) > 0 {
			outputs[ref] = data
		}
	}
	payload, err := json.Marshal(outputs)
	if err != nil {
		return nil, fmt.Errorf("marshal parent outputs for %s: %w", step.StepRef, err)
	}
	return payload, nil
}

// startAllReady starts every ready step of a run from a fresh read of its steps,
// for a run that is resumed or repaired. A run that waits for an undo starts nothing.
func (s *StepCallback) startAllReady(ctx context.Context, wc *wfCtx) error {
	if wc.run.Held() {
		return nil
	}
	scope, err := wc.scope()
	if err != nil {
		return err
	}
	statuses, err := s.store.ListStepRunStatusesByPipelineRunScoped(ctx, scope, wc.run.ID)
	if err != nil {
		return fmt.Errorf("list step run statuses by pipeline run: %w", err)
	}
	running, err := s.store.ListRunningStepRunsByPipelineRunScoped(ctx, scope, wc.run.ID, maxStepRunsListed)
	if err != nil {
		return fmt.Errorf("list running step runs by pipeline run: %w", err)
	}
	runnable, err := s.store.ListRunnableStepRunsByPipelineRunScoped(ctx, scope, wc.run.ID, maxStepRunsListed)
	if err != nil {
		return fmt.Errorf("list runnable step runs by pipeline run: %w", err)
	}

	return s.startAndFinish(ctx, wc, readySteps{
		candidates: runnable,
		running:    lo.Map(running, func(sr domain.PipelineStepRun, _ int) string { return sr.StepRef }),
		statuses:   statuses,
		again:      true,
	})
}

// startAndFinish starts what ready allows and finishes the steps that ended
// without a start.
func (s *StepCallback) startAndFinish(ctx context.Context, wc *wfCtx, ready readySteps) error {
	var jobs []jobStepStart
	ended, err := s.startReady(ctx, wc, ready, &jobs)
	if err != nil {
		return err
	}
	if err := s.engine.startJobSteps(ctx, jobs); err != nil {
		return fmt.Errorf("start ready steps: %w", err)
	}
	if len(ended) == 0 {
		return nil
	}
	// A child run may end here, which moves its parent. The parent is still
	// starting its own steps in this transition, so the child ends after them.
	if wc.run.ParentPipelineRunID != "" && s.effects != nil {
		s.effects.last = append(s.effects.last, func(ctx context.Context) error {
			return s.finishSteps(ctx, ended)
		})
		return nil
	}
	return s.finishSteps(ctx, ended)
}
