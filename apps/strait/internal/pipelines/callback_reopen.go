package pipelines

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"github.com/samber/lo"
	"go.opentelemetry.io/otel"

	"strait/internal/domain"
	storepkg "strait/internal/store"
)

// reopenRefused is the error ReopenSteps returns when the run or a step is in a state the retry
// and replay routes do not reopen. It wraps domain.ErrReopenRefused and its message says which.
func reopenRefused(format string, args ...any) error {
	return fmt.Errorf("%w: %s", domain.ErrReopenRefused, fmt.Sprintf(format, args...))
}

// reopenPlan is what ReopenSteps writes: the step runs to reset and the dependents that give
// back a count.
type reopenPlan struct {
	reopen  []storepkg.StepReopen
	uncount map[string]int
}

// planReopen decides whether the steps can be taken back to pending and what that changes.
//
// The steps that are reset are the refs named. A step that ended must be a job step: the wait
// kinds keep an approval or an event trigger under an id of the step run, which a second start
// would collide with. A running step is never reset, and a step that ended and whose dependencies
// are not all done would never be ready. A step counted its dependents when it ended: a
// dependent that has not started gives the count back, and one that has started or ended refuses
// the reset, since it already ran on the step's result.
//
//nolint:cyclop,gocognit,gocyclo,maintidx // Decides which ended steps move again; the retry rules read as one.
func planReopen(wc *wfCtx, stepRuns []domain.PipelineStepRun, refs []string) (*reopenPlan, error) {
	byRef := make(map[string]*domain.PipelineStepRun, len(stepRuns))
	for i := range stepRuns {
		byRef[stepRuns[i].StepRef] = &stepRuns[i]
	}
	resetting := make(map[string]struct{}, len(refs))
	for _, ref := range refs {
		if _, ok := byRef[ref]; !ok {
			return nil, reopenRefused("step %s has no step run in this pipeline run", ref)
		}
		resetting[ref] = struct{}{}
	}

	plan := &reopenPlan{uncount: map[string]int{}}
	for ref := range resetting {
		stepRun := byRef[ref]
		step, ok := wc.stepByRef[ref]
		if !ok {
			return nil, reopenRefused("step %s is not in the pipeline version of this run", ref)
		}
		//nolint:nilaway // Every ref in resetting was found in byRef above.
		if stepRun.Status == domain.StepRunning {
			return nil, reopenRefused("step %s is still running", ref)
		}
		ended := domain.ValidateStepReopen(stepRun.Status) == nil
		if ended && step.StepType != domain.PipelineStepTypeJob {
			return nil, reopenRefused("step %s is %s and only job steps that ended can be retried or replayed", ref, step.StepType)
		}
		//nolint:nilaway // Every ref in resetting was found in byRef above.
		if !ended && stepRun.StartedAt != nil {
			return nil, reopenRefused("step %s is waiting and has not ended", ref)
		}

		counted, outside := 0, 0
		for _, dependency := range lo.Uniq(step.DependsOn) {
			if _, also := resetting[dependency]; also {
				continue
			}
			outside++
			parent, ok := byRef[dependency]
			if !ok {
				continue
			}
			if parent.Counted && slices.Contains(wc.countedBy(dependency, parent.Status), ref) {
				counted++
			}
		}
		if ended && counted < outside {
			return nil, reopenRefused("step %s has a dependency that did not finish, so it would never start", ref)
		}
		plan.reopen = append(plan.reopen, storepkg.StepReopen{StepRunID: stepRun.ID, DepsCompleted: counted}) //nolint:nilaway // Every ref in resetting was found in byRef above.

		//nolint:nilaway // Every ref in resetting was found in byRef above.
		if !stepRun.Counted {
			continue
		}
		for _, dependent := range wc.countedBy(ref, stepRun.Status) {
			if _, also := resetting[dependent]; also {
				continue
			}
			child := byRef[dependent]
			if child == nil {
				continue
			}
			if child.StartedAt != nil || (child.Status != domain.StepPending && child.Status != domain.StepWaiting) {
				return nil, reopenRefused("step %s already ran on the result of %s: replay the steps from %s instead", dependent, ref, ref)
			}
			plan.uncount[child.ID]++
		}
	}
	return plan, nil
}

// ReopenSteps takes the named steps of a pipeline run back to pending so the engine runs them
// again: the retry route names one step and the replay route a step and everything after it.
//
// A failed or timed out run goes back to running. A paused run stays paused and the caller
// resumes it; a running one just has more to do. A run that completed, was canceled or compensated
// is refused, and so is a step the engine cannot run again (see planReopen). Everything happens
// under the run's lock, and a run that is running again starts the steps that are ready before
// the call returns. It returns how many step runs it reset.
//
//nolint:cyclop,gocognit,gocyclo,maintidx // Reopens steps and their run in one transition; the fenced writes stay in order.
func (s *StepCallback) ReopenSteps(ctx context.Context, pipelineRunID string, stepRefs []string) (int, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "pipeline.ReopenSteps")
	defer span.End()

	if len(stepRefs) == 0 {
		return 0, nil
	}
	reopened := 0
	err := s.inRunTransition(ctx, pipelineRunID, func(ctx context.Context, s *StepCallback) error {
		wc, err := s.loadWfCtx(ctx, pipelineRunID)
		if err != nil {
			return fmt.Errorf("load pipeline context: %w", err)
		}
		status := wc.run.Status
		if !domain.ReopensPipelineRun(status) && status != domain.WfStatusPaused && status != domain.WfStatusRunning {
			return reopenRefused("a pipeline run that is %s cannot be reopened", status)
		}
		scope, err := projectScopeOf(wc.run.ProjectID)
		if err != nil {
			return err
		}
		stepRuns, err := s.store.ListStepRunsWithCounts(ctx, scope, pipelineRunID)
		if err != nil {
			return fmt.Errorf("list step runs: %w", err)
		}
		plan, err := planReopen(wc, stepRuns, stepRefs)
		if err != nil {
			return err
		}

		if domain.ReopensPipelineRun(status) {
			if err := s.setPipelineRunStatus(ctx, wc.run.ProjectID, wc.run.ID, status, domain.WfStatusRunning,
				map[string]any{fieldFinishedAt: nil, fieldError: nil}); err != nil {
				return fmt.Errorf("reopen pipeline run: %w", err)
			}
			wc.run.Status = domain.WfStatusRunning
			wc.run.FinishedAt = nil
			s.after(ctx, func(ctx context.Context) { recordPipelineActiveRunDelta(ctx, 1) })
		}
		n, err := s.store.ReopenStepRuns(ctx, scope, pipelineRunID, plan.reopen, plan.uncount)
		if err != nil {
			return fmt.Errorf("reopen step runs: %w", err)
		}
		reopened = int(n)
		if reopened != len(plan.reopen) {
			return reopenRefused("%d of %s changed while it was reopened", len(plan.reopen)-reopened, strings.Join(stepRefs, ", "))
		}
		if wc.run.Status == domain.WfStatusRunning {
			if err := s.startAllReady(ctx, wc); err != nil {
				return fmt.Errorf("schedule runnable steps: %w", err)
			}
		}
		return nil
	})
	if err != nil {
		return 0, err
	}
	return reopened, nil
}
