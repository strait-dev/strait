package pipelines

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/google/uuid"
	"github.com/samber/lo"
	"go.opentelemetry.io/otel"

	"strait/internal/crashpoint"
	"strait/internal/domain"
	"strait/internal/publicid"
	"strait/internal/queue"
	"strait/internal/runs"
	storepkg "strait/internal/store"
)

// The undo takes back the work of a pipeline run that failed, timed out or was canceled. The run is
// final and stays as it ended; undo_state says how far its undo is.
//
// The transaction that starts an undo arms its timer, and every later move is made by the
// transaction that fires the timer while it holds the run. The first firings wait until no step is
// under way. Then the plan is made and saved, and each firing records the undo steps that ended and
// starts those whose turn it is. The end of an undo job only brings the timer forward, so a lost
// wake costs a delay and never an undo.

const (
	// undoStepPoll is how soon an undo looks again at a step that may still be working. The late
	// answer of a canceled job sends no wake.
	undoStepPoll = 5 * time.Second
	// undoWatch is how soon an undo looks at its jobs when no wake came.
	undoWatch = time.Minute
	// undoStartLimit bounds the undo jobs one transaction starts.
	undoStartLimit = 64
	// undoActor is the creator of the job runs of an undo.
	undoActor = "system:pipeline-compensation"
)

// UndoPlan is what the undo of a pipeline run does, in the order it does it: the steps that depend
// on others come first.
type UndoPlan struct {
	PipelineRunID string           `json:"pipeline_run_id"`
	UndoState     domain.UndoState `json:"undo_status,omitempty"`
	Steps         []UndoPlanStep   `json:"steps"`
}

// UndoPlanStep is one step to undo. The status and what follows it are set once the undo made its
// plan.
type UndoPlanStep struct {
	StepRef           string          `json:"step_ref"`
	StepRunID         string          `json:"step_run_id"`
	CompensationJobID string          `json:"undo_job_id"`
	TimeoutSecs       int             `json:"timeout_secs,omitempty"`
	OriginalOutput    json.RawMessage `json:"original_output,omitempty"`
	// OriginalOutputRef is set in place of OriginalOutput when the output is in object storage.
	OriginalOutputRef *domain.ValueRef `json:"original_output_ref,omitempty"`
	Status            string           `json:"status,omitempty"`
	JobRunID          string           `json:"job_run_id,omitempty"`
	Error             string           `json:"error,omitempty"`
	StartedAt         *time.Time       `json:"started_at,omitempty"`
	FinishedAt        *time.Time       `json:"finished_at,omitempty"`
	// from is who the undo step takes OriginalOutputRef from.
	from storepkg.ValueOwner
}

// CheckUndoRequest returns an error wrapping domain.ErrUndoRefused when a run in this state cannot be
// undone on request.
func CheckUndoRequest(run *domain.PipelineRun) error {
	switch {
	case run == nil:
		return fmt.Errorf("%w: no pipeline run", domain.ErrUndoRefused)
	case run.UndoState == domain.UndoRunning:
		return fmt.Errorf("%w: the undo of pipeline run %s is already running", domain.ErrUndoRefused, run.ID)
	case run.UndoState != domain.UndoNone:
		return fmt.Errorf("%w: the undo of pipeline run %s already ended as %s", domain.ErrUndoRefused, run.ID, run.UndoState)
	case !run.Status.Undoable():
		return fmt.Errorf("%w: pipeline run %s is %s and only a failed, timed out or canceled run can be undone", domain.ErrUndoRefused, run.ID, run.Status)
	default:
		return nil
	}
}

// canUndo reports whether any step may leave something to undo: a step with an undo job, or a
// sub-pipeline, whose runs have an undo of their own.
func canUndo(steps []domain.PipelineStep) bool {
	for i := range steps {
		if steps[i].CompensationJobID != "" || steps[i].StepType == domain.PipelineStepTypeSubPipeline {
			return true
		}
	}
	return false
}

// NewUndoPlan is the plan for what the steps of a run left behind, or a plan with no steps. A step
// that started and never answered is in it with no output, because its work may be done.
func NewUndoPlan(run *domain.PipelineRun, steps []domain.PipelineStep, work []storepkg.UndoStepWork) *UndoPlan {
	plan := &UndoPlan{PipelineRunID: run.ID, UndoState: run.UndoState, Steps: []UndoPlanStep{}}
	byRef := make(map[string]*storepkg.UndoStepWork, len(work))
	for i := range work {
		byRef[work[i].StepRef] = &work[i]
	}
	for _, i := range slices.Backward(undoOrder(steps)) {
		step := &steps[i]
		left, ok := byRef[step.StepRef]
		if step.CompensationJobID == "" || !ok {
			continue
		}
		output, undo := leftBehind(run.ProjectID, left)
		if !undo {
			continue
		}
		plan.Steps = append(plan.Steps, UndoPlanStep{
			StepRef: step.StepRef, StepRunID: left.StepRunID, CompensationJobID: step.CompensationJobID,
			TimeoutSecs: step.CompensationTimeoutSecs, OriginalOutput: output.inline,
			OriginalOutputRef: output.ref, from: output.from,
		})
	}
	return plan
}

// SavedUndoPlan is the plan an undo made, with what became of each step.
func SavedUndoPlan(run *domain.PipelineRun, steps []domain.PipelineStep, saved []domain.CompensationRun) (*UndoPlan, error) {
	plan := &UndoPlan{PipelineRunID: run.ID, UndoState: run.UndoState, Steps: make([]UndoPlanStep, len(saved))}
	timeouts := make(map[string]int, len(steps))
	for i := range steps {
		timeouts[steps[i].StepRef] = steps[i].CompensationTimeoutSecs
	}
	for i := range saved {
		one := &saved[i]
		var input undoJobInput
		if err := json.Unmarshal(one.Input, &input); err != nil {
			return nil, fmt.Errorf("decode input of undo step %s: %w", one.StepRef, err)
		}
		plan.Steps[i] = UndoPlanStep{
			StepRef: one.StepRef, StepRunID: one.StepRunID, CompensationJobID: one.CompensationJobID,
			TimeoutSecs: timeouts[one.StepRef], OriginalOutput: input.OriginalStepOutput,
			OriginalOutputRef: one.OriginalOutputRef,
			Status:            one.Status, JobRunID: one.JobRunID, Error: one.Error,
			StartedAt: one.StartedAt, FinishedAt: one.FinishedAt,
		}
	}
	return plan, nil
}

// lateAnswer is what the job of a canceled or timed out run reported afterwards.
type lateAnswer struct {
	Status domain.RunStateName `json:"status"`
	Result json.RawMessage     `json:"result"`
	// ResultRef is set in place of Result for a large one, which the run keeps.
	ResultRef *domain.ValueRef `json:"result_ref"`
}

// leftOutput is the output a step left, inline or as a reference of from.
type leftOutput struct {
	inline json.RawMessage
	ref    *domain.ValueRef
	from   storepkg.ValueOwner
}

// leftBehind reports whether a step may have done its work, and the output it gave if it is known. A
// job that answered with a failure said itself that its work is not done.
func leftBehind(projectID string, w *storepkg.UndoStepWork) (leftOutput, bool) {
	ofRun := storepkg.RunValueOwner(projectID, w.JobRunID)
	if w.Status == domain.StepCompleted {
		return leftOutput{w.Output, w.OutputRef, storepkg.StepValueOwner(projectID, w.StepRunID)}, true
	}
	if w.State == domain.RunStateCompleted {
		return leftOutput{w.Result, w.ResultRef, ofRun}, true
	}
	if !w.Started {
		return leftOutput{}, false
	}
	if len(w.Late) > 0 {
		var late lateAnswer
		if err := json.Unmarshal(w.Late, &late); err == nil {
			return leftOutput{late.Result, late.ResultRef, ofRun}, late.Status == domain.RunStateCompleted
		}
	}
	if w.State == domain.RunStateFailed || w.State == domain.RunStateDeadLetter {
		switch w.FailureReason {
		case domain.FailureReasonJobError, domain.FailureReasonNonRetryable, domain.FailureReasonCodeChanged:
			return leftOutput{}, false
		default:
		}
	}
	return leftOutput{}, true
}

// undoOrder is the order an undo runs backwards: the definition's own order when it lists every
// dependency first, and the topological order otherwise.
func undoOrder(steps []domain.PipelineStep) []int {
	g := newStepGraph(steps)
	if g.listedAfterDependencies() {
		return lo.Range(len(steps))
	}
	return g.topoOrder()
}

// undoJobInput is the payload of an undo job, with its ids as a request takes them. The saved input of a step with a large output leaves the
// output out: the step keeps the reference, and the job gets the output itself.
type undoJobInput struct {
	PipelineRunID      string          `json:"pipeline_run_id"`
	StepRunID          string          `json:"step_run_id"`
	StepRef            string          `json:"step_ref"`
	CompensationJobID  string          `json:"undo_job_id"`
	OriginalStepOutput json.RawMessage `json:"original_step_output"`
}

// UnmarshalJSON also reads an input that was saved with the old name of undo_job_id.
func (in *undoJobInput) UnmarshalJSON(data []byte) error {
	type current undoJobInput
	saved := struct {
		*current

		Old string `json:"compensation_job_id"`
	}{current: (*current)(in)}
	if err := json.Unmarshal(data, &saved); err != nil {
		return err
	}
	in.CompensationJobID = cmp.Or(in.CompensationJobID, saved.Old)
	return nil
}

// beginUndoAtEnd starts the undo of a run that just ended, in the transaction that ended it: always
// for a canceled run, and for a failed or timed out one when its pipeline asks for it. A retry that still
// waits for the undo of its original did no work.
func (s *StepCallback) beginUndoAtEnd(ctx context.Context, run *domain.PipelineRun) error {
	if run.Held() || !run.Status.Undoable() {
		return nil
	}
	d, err := s.loadDefinition(ctx, run)
	if err != nil {
		return fmt.Errorf("load the steps to undo: %w", err)
	}
	if !canUndo(d.steps) {
		return nil
	}
	if run.Status == domain.WfStatusCanceled {
		return s.beginUndo(ctx, run, s.store.BeginPipelineUndo)
	}
	return s.beginUndo(ctx, run, s.store.BeginPipelineUndoOnFailure)
}

func (s *StepCallback) beginUndo(
	ctx context.Context,
	run *domain.PipelineRun,
	begin func(context.Context, storepkg.ProjectScope, string) (bool, error),
) error {
	scope, err := projectScopeOf(run.ProjectID)
	if err != nil {
		return err
	}
	begun, err := begin(ctx, scope, run.ID)
	if err != nil {
		return fmt.Errorf("start undo: %w", err)
	}
	if begun {
		run.UndoState = domain.UndoRunning
	}
	return nil
}

// UndoPipelineRun starts the undo of a run that ended without one and returns the run. It refuses with
// domain.ErrUndoRefused a run that CheckUndoRequest refuses, one with nothing to undo, and one that was
// retried: the undo would take back the work of the retry.
func (s *StepCallback) UndoPipelineRun(ctx context.Context, pipelineRunID string) (*domain.PipelineRun, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "pipeline.UndoPipelineRun")
	defer span.End()

	var run *domain.PipelineRun
	err := s.inRunTransition(ctx, pipelineRunID, func(ctx context.Context, s *StepCallback) error {
		wc, err := s.loadWfCtx(ctx, pipelineRunID)
		if err != nil {
			return err
		}
		run = wc.run
		if err := CheckUndoRequest(run); err != nil {
			return err
		}
		if !canUndo(wc.steps) {
			return fmt.Errorf("%w: no step of pipeline run %s has an undo job", domain.ErrUndoRefused, run.ID)
		}
		scope, err := wc.scope()
		if err != nil {
			return err
		}
		retried, err := s.store.HasPipelineRetry(ctx, scope, run.ID)
		if err != nil {
			return err
		}
		if retried {
			return fmt.Errorf("%w: pipeline run %s was retried, and the undo would take back the work of the retry", domain.ErrUndoRefused, run.ID)
		}
		return s.beginUndo(ctx, run, s.store.BeginPipelineUndo)
	})
	if err != nil {
		return nil, err
	}
	return run, nil
}

// wakeUndo brings the undo of a run forward once the current transaction has committed. The undo
// looks again by itself, so a failed wake is only logged.
func (s *StepCallback) wakeUndo(ctx context.Context, projectID, pipelineRunID string) {
	root := s.outside()
	s.after(ctx, func(ctx context.Context) {
		scope, err := projectScopeOf(projectID)
		if err == nil {
			err = root.store.WakePipelineUndo(ctx, scope, pipelineRunID, 0)
		}
		if err != nil {
			root.logger.Warn("undo of a pipeline run was not woken", "pipeline_run_id", pipelineRunID, "error", err)
		}
	})
}

// wakeUndoOfStep wakes the undo of a run whose step job ended after the run did, if it waits for it.
func (s *StepCallback) wakeUndoOfStep(ctx context.Context, run *domain.PipelineRun) {
	if run.UndoState == domain.UndoRunning {
		s.wakeUndo(ctx, run.ProjectID, run.ID)
	}
}

// wakeUndoOfJob wakes the undo that run belongs to and reports whether run is an undo job. The undo
// itself records the end of the job.
func (s *StepCallback) wakeUndoOfJob(ctx context.Context, run *domain.JobRun) bool {
	if !isCompensationJobRun(run) {
		return false
	}
	if id := run.Metadata[domain.RunMetadataCompensationPipelineRunID]; id != "" {
		s.wakeUndo(ctx, run.ProjectID, id)
	}
	return true
}

func isCompensationJobRun(run *domain.JobRun) bool {
	return run != nil && run.Metadata[domain.RunMetadataCompensationRunID] != ""
}

// advanceUndo moves the undo of a run one step on. Its caller fired the undo timer in this
// transition and holds the run with its child runs.
func (s *StepCallback) advanceUndo(ctx context.Context, pipelineRunID string) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "pipeline.advanceUndo")
	defer span.End()

	run, err := s.store.GetPipelineRun(ctx, pipelineRunID)
	if err != nil {
		if errors.Is(err, storepkg.ErrPipelineRunNotFound) {
			return nil
		}
		return fmt.Errorf("load pipeline run to undo: %w", err)
	}
	if run.UndoState != domain.UndoRunning {
		return nil
	}
	return s.advanceUndoOf(ctx, run)
}

// advanceUndoOf is advanceUndo for a run whose undo is running.
func (s *StepCallback) advanceUndoOf(ctx context.Context, run *domain.PipelineRun) error {
	wc, err := s.wfCtxFor(ctx, run)
	if err != nil {
		return fmt.Errorf("load pipeline context: %w", err)
	}
	scope, err := wc.scope()
	if err != nil {
		return err
	}
	if err := s.store.SettleUndoSteps(ctx, scope, run.ID); err != nil {
		return err
	}
	steps, err := s.store.ListUndoSteps(ctx, scope, run.ID)
	if err != nil {
		return err
	}
	if len(steps) == 0 {
		wait, err := s.waitForSteps(ctx, scope, run)
		if err != nil {
			return err
		}
		if wait > 0 {
			return s.store.WakePipelineUndo(ctx, scope, run.ID, wait)
		}
		if steps, err = s.planUndo(ctx, scope, wc); err != nil {
			return err
		}
	}

	wait, err := s.startUndoSteps(ctx, scope, wc, steps)
	if err != nil {
		return err
	}
	if slices.ContainsFunc(steps, undoStepOpen) {
		return s.store.WakePipelineUndo(ctx, scope, run.ID, wait)
	}
	return s.endUndo(ctx, scope, run, steps)
}

func undoStepOpen(step domain.CompensationRun) bool {
	return step.Status == domain.CompensationPending || step.Status == domain.CompensationRunning
}

// waitForSteps ends what the steps of the run have not begun, starts the undo of its child runs, and
// returns how long to wait before looking again, or 0 when nothing of the run works any more.
func (s *StepCallback) waitForSteps(ctx context.Context, scope storepkg.ProjectScope, run *domain.PipelineRun) (time.Duration, error) {
	waiting, err := s.undoChildRuns(ctx, scope, run)
	if err != nil {
		return 0, err
	}
	canceled, err := s.store.CancelIdleJobRunsByPipelineRun(ctx, scope, run.ID, time.Now(), "the pipeline run is being undone")
	if err != nil {
		return 0, err
	}
	if canceled > 0 {
		jobs, err := s.store.ListCanceledStepJobIDsScoped(ctx, scope, run.ID)
		if err != nil {
			return 0, fmt.Errorf("read the jobs of the canceled runs: %w", err)
		}
		s.ReleaseDependents(ctx, jobs...)
	}
	work, err := s.store.ListUndoStepWork(ctx, scope, run.ID)
	if err != nil {
		return 0, err
	}
	// The end of a job wakes the undo, so the wait only has to catch what sends no wake.
	wait := undoStepPoll
	for i := range work {
		if !work[i].UnderWay {
			continue
		}
		waiting = true
		if left := work[i].LeaseLeft; left > 0 {
			wait = min(wait, left+time.Millisecond)
		}
	}
	if !waiting {
		return 0, nil
	}
	return wait, nil
}

// undoChildRuns ends the child runs that are still open, starts the undo of those that ended without
// one, and reports whether any child run is still being undone. A completed child run is the work of its
// step, which the undo job of that step takes back.
func (s *StepCallback) undoChildRuns(ctx context.Context, scope storepkg.ProjectScope, run *domain.PipelineRun) (bool, error) {
	children, err := s.store.GetPipelineRunsByParentScoped(ctx, scope, run.ID)
	if err != nil {
		return false, fmt.Errorf("list child runs to undo: %w", err)
	}
	waiting := false
	var open []string
	for i := range children {
		child := &children[i]
		switch {
		case !child.Status.IsTerminal():
			open = append(open, child.ID)
		case child.UndoState == domain.UndoRunning:
			waiting = true
		case child.UndoState == domain.UndoNone && child.Status.Undoable():
			started, err := s.beginChildUndo(ctx, child)
			if err != nil {
				return false, err
			}
			waiting = waiting || started
		default:
		}
	}
	if len(open) == 0 {
		return waiting, nil
	}
	if err := s.closeChildRuns(ctx, scope, open); err != nil {
		return false, err
	}
	return true, nil
}

// closeChildRuns cancels child runs that are still open, with everything below them.
func (s *StepCallback) closeChildRuns(ctx context.Context, scope storepkg.ProjectScope, open []string) error {
	closed, err := closeRunTrees(ctx, s.store, scope, open, domain.PipelineRunEnd{
		Status: domain.WfStatusCanceled,
		Error:  "the parent pipeline run is being undone",
		From:   []domain.PipelineRunStatus{domain.WfStatusRunning, domain.WfStatusPaused},
	})
	if err != nil {
		return err
	}
	for i := range closed {
		if err := s.reportClosedRun(ctx, &closed[i]); err != nil {
			return err
		}
	}
	return nil
}

// beginChildUndo starts the undo of a child run that ended, and reports whether it has steps to undo.
func (s *StepCallback) beginChildUndo(ctx context.Context, child *domain.PipelineRun) (bool, error) {
	d, err := s.loadDefinition(ctx, child)
	if err != nil {
		return false, fmt.Errorf("load the steps of a child run to undo: %w", err)
	}
	if !canUndo(d.steps) {
		return false, nil
	}
	if err := s.beginUndo(ctx, child, s.store.BeginPipelineUndo); err != nil {
		return false, err
	}
	return true, nil
}

// planUndo saves the plan of the undo, now that no step works any more.
func (s *StepCallback) planUndo(ctx context.Context, scope storepkg.ProjectScope, wc *wfCtx) ([]domain.CompensationRun, error) {
	work, err := s.store.ListUndoStepWork(ctx, scope, wc.run.ID)
	if err != nil {
		return nil, err
	}
	plan := NewUndoPlan(wc.run, wc.steps, work)
	if len(plan.Steps) == 0 {
		return nil, nil
	}
	steps := make([]domain.CompensationRun, len(plan.Steps))
	from := make(map[string]storepkg.ValueOwner)
	for i := range plan.Steps {
		step := &plan.Steps[i]
		input, err := json.Marshal(undoJobInput{
			PipelineRunID: publicid.Encode(domain.IDPrefixRun, wc.run.ID),
			StepRunID:     publicid.Encode(domain.IDPrefixPipelineStepRun, step.StepRunID), StepRef: step.StepRef,
			CompensationJobID: publicid.Encode(domain.IDPrefixJob, step.CompensationJobID), OriginalStepOutput: step.OriginalOutput,
		})
		if err != nil {
			return nil, fmt.Errorf("encode input of undo step %s: %w", step.StepRef, err)
		}
		steps[i] = domain.CompensationRun{
			// The ids grow in plan order, which is the order the steps are listed in.
			ID: uuid.Must(uuid.NewV7()).String(), PipelineRunID: wc.run.ID, StepRunID: step.StepRunID,
			StepRef: step.StepRef, CompensationJobID: step.CompensationJobID,
			Status: domain.CompensationPending, Input: input, OriginalOutputRef: step.OriginalOutputRef,
		}
		if step.OriginalOutputRef != nil {
			from[steps[i].ID] = step.from
			s.values.readThrough(steps[i].ID, step.from)
		}
	}
	if err := s.store.CreateUndoSteps(ctx, scope, steps, from); err != nil {
		return nil, err
	}
	crashpoint.Hit(crashpoint.PipelineUndoPlanned)
	return steps, nil
}

// startUndoSteps starts the undo steps whose turn it is: the undo of every step that depends on
// theirs has ended, well or not. It updates steps and returns how long to wait before looking again.
//
//nolint:cyclop,gocognit,gocyclo,maintidx // Starts the undo jobs of one firing; the refusals stay beside the order they depend on.
func (s *StepCallback) startUndoSteps(ctx context.Context, scope storepkg.ProjectScope, wc *wfCtx, steps []domain.CompensationRun) (time.Duration, error) {
	if wc.dependents == nil {
		wc.dependents = dependentsByRef(wc.steps)
	}
	open := make(map[string]struct{}, len(steps))
	for i := range steps {
		if undoStepOpen(steps[i]) {
			open[steps[i].StepRef] = struct{}{}
		}
	}
	isOpen := func(ref string) bool { _, ok := open[ref]; return ok }

	var ids, jobRunIDs []string
	wait := undoWatch
	// A step comes after every step that depends on it, so one that ends here frees the steps
	// behind it in the same pass.
	for i := range steps {
		step := &steps[i]
		if step.Status != domain.CompensationPending || slices.ContainsFunc(descendants(wc.dependents, step.StepRef), isOpen) {
			continue
		}
		if len(ids) == undoStartLimit {
			wait = 0
			break
		}
		job, err := s.undoJobRun(ctx, wc, step)
		if errors.Is(err, errValuesWanted) {
			// The other steps of this firing ask for their values too.
			continue
		}
		if err != nil {
			return 0, fmt.Errorf("start undo of step %s: %w", step.StepRef, err)
		}
		err = s.enqueueUndoJob(ctx, job)
		if overProjectLimit(err) {
			// A limit of the project delays an undo and never ends it.
			_, delay := retryAfter(0, err)
			wait = max(delay, undoStepPoll)
			break
		}
		if errors.Is(err, storepkg.ErrJobNotFound) || errors.Is(err, storepkg.ErrJobVersionNotFound) {
			// The undo job is gone, so this step can never be undone. The others still are.
			if err := s.store.FailUndoStep(ctx, scope, step.ID, "the undo job does not exist any more"); err != nil {
				return 0, err
			}
			step.Status = domain.CompensationFailed
			delete(open, step.StepRef)
			continue
		}
		if err != nil {
			return 0, fmt.Errorf("start undo of step %s: %w", step.StepRef, err)
		}
		ids, jobRunIDs = append(ids, step.ID), append(jobRunIDs, job.ID)
		step.Status, step.JobRunID = domain.CompensationRunning, job.ID
	}
	if err := s.values.wanted(); err != nil {
		return 0, err
	}
	if len(ids) == 0 {
		return wait, nil
	}
	if err := s.store.StartUndoSteps(ctx, scope, ids, jobRunIDs); err != nil {
		return 0, err
	}
	crashpoint.Hit(crashpoint.PipelineUndoStepsStarted)
	return wait, nil
}

// overProjectLimit reports whether err refuses a run because its project is over its enqueue rate or
// over a usage limit. A usage limit is known by its method: this module does not import usage.
func overProjectLimit(err error) bool {
	var limit interface {
		OverLimit() (kind string, limit int64)
	}
	return errors.Is(err, queue.ErrEnqueueThrottled) || errors.As(err, &limit)
}

// enqueueUndoJob creates the job run behind a savepoint, so a refused one leaves the transition usable.
func (s *StepCallback) enqueueUndoJob(ctx context.Context, run *domain.JobRun) error {
	return s.store.RunInTx(ctx, func(ctx context.Context, _ *storepkg.Queries) error {
		return s.engine.queue.Enqueue(ctx, run)
	})
}

// undoJobRun is the one job run that undoes a step. It names no step run, so the deadline of the
// pipeline run does not reach it. It returns errValuesWanted when a large value has to be moved first.
func (s *StepCallback) undoJobRun(ctx context.Context, wc *wfCtx, step *domain.CompensationRun) (*domain.JobRun, error) {
	payload := step.Input
	if step.OriginalOutputRef != nil {
		output, ok, err := s.values.output(wc.run.ProjectID, step.ID, nil, step.OriginalOutputRef)
		if err != nil {
			return nil, err
		}
		if !ok {
			return nil, errValuesWanted
		}
		var input undoJobInput
		if err := json.Unmarshal(step.Input, &input); err != nil {
			return nil, fmt.Errorf("decode input: %w", err)
		}
		input.OriginalStepOutput = output
		if payload, err = json.Marshal(input); err != nil {
			return nil, fmt.Errorf("encode input: %w", err)
		}
	}
	// The job is not read here: the insert pins its version, queue and mode.
	job := &domain.Job{ID: step.CompensationJobID, ProjectID: wc.run.ProjectID}
	// The undo stays in the trace of the pipeline run, not in that of the timer that starts it.
	trace := storepkg.ContextInTrace(ctx, wc.run.TraceContext["traceparent"], wc.run.TraceContext["tracestate"])
	run := runs.NewRun(job, runs.Spec{Run: domain.JobRun{
		Tags:                wc.run.Tags,
		Payload:             payload,
		TriggeredBy:         domain.TriggerPipeline,
		TimeoutSecsOverride: wc.stepByRef[step.StepRef].CompensationTimeoutSecs,
		CreatedBy:           undoActor,
		Metadata: storepkg.WithRunTrace(trace, map[string]string{
			domain.RunMetadataCompensationRunID:         step.ID,
			domain.RunMetadataCompensationPipelineRunID: wc.run.ID,
			domain.RunMetadataCompensationStepRef:       step.StepRef,
		}),
	}})
	if !s.values.savePayload(run) {
		return nil, errValuesWanted
	}
	return run, nil
}

// endUndo records the end of the undo and lets go what waited for it: the retries of the run, and the
// undo of its parent.
func (s *StepCallback) endUndo(ctx context.Context, scope storepkg.ProjectScope, run *domain.PipelineRun, steps []domain.CompensationRun) error {
	state, outcome := domain.UndoDone, outcomeSuccess
	if slices.ContainsFunc(steps, func(step domain.CompensationRun) bool { return step.Status == domain.CompensationFailed }) {
		state, outcome = domain.UndoFailed, "failure"
	}
	if err := s.store.EndPipelineUndo(ctx, scope, run.ID, state); err != nil {
		return err
	}
	s.after(ctx, func(ctx context.Context) { RecordPipelineCompensation(ctx, outcome) })
	if run.ParentPipelineRunID != "" {
		s.wakeUndo(ctx, run.ProjectID, run.ParentPipelineRunID)
	}
	held, err := s.store.StartRunsHeldByUndo(ctx, scope, run.ID)
	if err != nil {
		return err
	}
	for _, id := range held {
		if err := s.ReconcilePipelineRun(ctx, id); err != nil {
			return fmt.Errorf("start the retry that waited for the undo: %w", err)
		}
	}
	crashpoint.Hit(crashpoint.PipelineUndoEnded)
	return nil
}
