package pipelines

import (
	"context"
	"errors"
	"fmt"

	"github.com/samber/lo"

	"strait/internal/domain"
	"strait/internal/runs"
	"strait/internal/store"
)

// RunKindStore is what controlling pipeline runs reads and writes beside the engine.
type RunKindStore interface {
	transactor
	replayLimitStore
	GetPipelineRunScoped(ctx context.Context, scope store.ProjectScope, id string) (*domain.PipelineRun, error)
	GetPipelineRunsByIDsScoped(ctx context.Context, scope store.ProjectScope, ids []string) (map[string]*domain.PipelineRun, error)
	UpdatePipelineRunStatusScoped(ctx context.Context, scope store.ProjectScope, id string, from, to domain.PipelineRunStatus, fields map[string]any) error
	MarkJobRunsPausedByPipelineRun(ctx context.Context, pipelineRunID string) (int64, error)
	GetStepRunByPipelineRunAndRefScoped(ctx context.Context, scope store.ProjectScope, pipelineRunID, stepRef string) (*domain.PipelineStepRun, error)
	GetRunsByIDsScoped(ctx context.Context, scope store.TenantScope, ids []string) (map[string]*domain.JobRun, error)
	ListPipelineStepRunsByIDsScoped(ctx context.Context, scope store.ProjectScope, ids []string) ([]domain.PipelineStepRun, error)
	LockPipelineRunTreesScoped(ctx context.Context, scope store.ProjectScope, ids []string) ([]domain.PipelineRun, error)
	ListStepJobRunIDsScoped(ctx context.Context, scope store.ProjectScope, pipelineRunIDs []string) ([]string, error)
}

var _ RunKindStore = (*store.Queries)(nil)

// RunKind controls pipeline runs for the runs module, and takes the locks of its bulk requests.
type RunKind struct {
	store    RunKindStore
	trees    runs.TreeLocker
	engine   *PipelineEngine
	callback *StepCallback
}

var (
	_ runs.Kind      = (*RunKind)(nil)
	_ runs.BulkLocks = (*RunKind)(nil)
)

// NewRunKind returns the kind of pipeline runs. The store, the trees, the engine and the callback are on one database handle
// that routes statements into the transaction of the context (store.NewWithContextRouting).
func NewRunKind(db RunKindStore, trees runs.TreeLocker, engine *PipelineEngine, callback *StepCallback) (*RunKind, error) {
	if db == nil || trees == nil || engine == nil || callback == nil {
		return nil, errors.New("the kind of pipeline runs needs a store, the lock of run trees, the engine and the step callback")
	}
	return &RunKind{store: db, trees: trees, engine: engine, callback: callback}, nil
}

const reasonPipelineCanceled = "pipeline canceled by user"

func pipelineCancel(by runs.Request) domain.PipelineRunEnd {
	return domain.PipelineRunEnd{Status: domain.WfStatusCanceled, Error: by.CancelReason(), Reason: reasonPipelineCanceled}
}

// Cancel implements runs.Kind.
func (k *RunKind) Cancel(ctx context.Context, run runs.Ref, by runs.Request) (runs.Outcome, error) {
	if !run.Status.IsFinal() {
		ended, err := k.callback.EndRuns(ctx, run.Project, []string{run.ID}, pipelineCancel(by))
		if err != nil {
			return runs.Outcome{}, fmt.Errorf("cancel pipeline run: %w", err)
		}
		if len(ended) > 0 {
			return kindOutcome(run, domain.WfStatusCanceled), nil
		}
		// The run ended since it was read.
		current, err := k.store.GetPipelineRunScoped(ctx, run.Project, run.ID)
		if err != nil {
			return runs.Outcome{}, pipelineRunError("read pipeline run to cancel", err)
		}
		run.Status = domain.RunStateName(current.Status)
	}
	if run.Status != domain.RunStateCanceled {
		return runs.Outcome{}, &runs.InvalidStatusError{Status: run.Status, Operation: runs.OperationCancel}
	}
	below, err := k.callback.CancelBelow(ctx, run.Project, run.ID)
	if err != nil {
		return runs.Outcome{}, fmt.Errorf("cancel what is left below a canceled pipeline run: %w", err)
	}
	out := kindOutcome(run, domain.WfStatusCanceled)
	out.Below = below
	return out, nil
}

// CancelAll implements runs.Kind. Every run is closed before any parent hears of it, so a parent that is canceled
// too is not failed by its child first.
func (k *RunKind) CancelAll(ctx context.Context, list []runs.Ref, by runs.Request) error {
	if len(list) == 0 {
		return nil
	}
	if _, err := k.callback.EndRuns(ctx, list[0].Project, refIDs(list), pipelineCancel(by)); err != nil {
		return fmt.Errorf("cancel pipeline runs: %w", err)
	}
	return nil
}

// Pause implements runs.Kind. One transaction pauses the run and the job runs of its steps, so a pause holds every
// step or none.
func (k *RunKind) Pause(ctx context.Context, run runs.Ref, _ runs.Request) (runs.Outcome, error) {
	if run.Status == domain.RunStatePaused {
		return kindOutcome(run, domain.WfStatusPaused), nil
	}
	if run.Status != domain.RunStateRunning {
		return runs.Outcome{}, &runs.InvalidStatusError{Status: run.Status, Operation: runs.OperationPause}
	}
	err := k.store.RunInTx(ctx, func(ctx context.Context, q *store.Queries) error {
		err := q.UpdatePipelineRunStatusScoped(ctx, run.Project, run.ID, domain.WfStatusRunning, domain.WfStatusPaused, nil)
		if err != nil {
			return err
		}
		_, err = q.MarkJobRunsPausedByPipelineRun(ctx, run.ID)
		return err
	})
	if err != nil {
		return runs.Outcome{}, pipelineRunError("pause pipeline run", err)
	}
	return kindOutcome(run, domain.WfStatusPaused), nil
}

// Resume implements runs.Kind.
func (k *RunKind) Resume(ctx context.Context, run runs.Ref, _ runs.Request) (runs.Outcome, error) {
	if run.Status != domain.RunStatePaused {
		return runs.Outcome{}, &runs.InvalidStatusError{Status: run.Status, Operation: runs.OperationResume}
	}
	if err := k.callback.ResumePipelineRun(ctx, run.ID); err != nil {
		return runs.Outcome{}, pipelineRunError("resume pipeline run", err)
	}
	return kindOutcome(run, domain.WfStatusRunning), nil
}

// Replay implements runs.Kind. It is the one kind that can keep the results of the steps that completed.
func (k *RunKind) Replay(ctx context.Context, run runs.Ref, req runs.ReplayRequest) (runs.Replay, error) {
	made, err := k.replay(ctx, run, req)
	if errors.Is(err, domain.ErrPipelineDisabled) {
		return runs.Replay{}, fmt.Errorf("%w: %w", runs.ErrReplayTargetDisabled, err)
	}
	if err != nil {
		return runs.Replay{}, pipelineRunError("replay pipeline run", err)
	}
	return runs.Replay{
		RunID: made.ID, Kind: domain.RunKindPipeline, TargetID: made.PipelineID, //nolint:nilaway // A replay that returns no error returns its run.
		OriginalID: run.ID, From: run.Status,
	}, nil
}

// pipelineRunError names the failure of an operation, with the errors of the runs module for what it shares with the
// other kinds.
func pipelineRunError(operation string, err error) error {
	switch {
	case errors.Is(err, store.ErrPipelineRunNotFound):
		return fmt.Errorf("%s: %w: %w", operation, runs.ErrRunNotFound, err)
	case errors.Is(err, store.ErrPipelineRunStatusConflict), errors.Is(err, domain.ErrPipelineRunNotPaused):
		return fmt.Errorf("%s: %w: %w", operation, store.ErrRunConflict, err)
	default:
		return fmt.Errorf("%s: %w", operation, err)
	}
}

func kindOutcome(run runs.Ref, to domain.PipelineRunStatus) runs.Outcome {
	status := domain.RunStateName(to)
	return runs.Outcome{
		RunID: run.ID, Kind: domain.RunKindPipeline, TargetID: run.TargetID,
		From: run.Status, To: status, Changed: run.Status != status,
	}
}

func refIDs(list []runs.Ref) []string {
	return lo.Map(list, func(run runs.Ref, _ int) string { return run.ID })
}

// LockCancel implements runs.BulkLocks (specs/bulk-kinds). Every pipeline run is locked in one statement: a second
// one for the pipeline runs of the job runs could wait for a run whose holder waits for the first. No step of them
// starts after that, so the job runs of the steps are known, and every other run is locked in one statement too.
func (k *RunKind) LockCancel(ctx context.Context, project store.ProjectScope, pipelineRunIDs, otherRunIDs []string) error {
	owners, err := k.owners(ctx, project, otherRunIDs)
	if err != nil {
		return err
	}
	others := otherRunIDs
	if named := lo.Union(pipelineRunIDs, owners); len(named) > 0 {
		locked, err := k.store.LockPipelineRunTreesScoped(ctx, project, named)
		if err != nil {
			return err
		}
		// The end of a step can end the parents of its run too, so the steps of every locked run count.
		steps, err := k.store.ListStepJobRunIDsScoped(ctx, project,
			lo.Map(locked, func(run domain.PipelineRun, _ int) string { return run.ID }))
		if err != nil {
			return err
		}
		others = lo.Union(otherRunIDs, steps)
	}
	if len(others) == 0 {
		return nil
	}
	return k.trees.LockRunTreesToCancel(ctx, project, others)
}

// LockReplayRows implements runs.BulkLocks. A replay locks the run it replays, and for a run that still waits for
// the undo of an older one that older run too.
func (k *RunKind) LockReplayRows(ctx context.Context, project store.ProjectScope, pipelineRunIDs []string) error {
	found, err := k.store.GetPipelineRunsByIDsScoped(ctx, project, pipelineRunIDs)
	if err != nil {
		return err
	}
	ids := lo.Keys(found)
	for _, run := range found {
		if run.WaitsForUndoOf != "" {
			ids = append(ids, run.WaitsForUndoOf)
		}
	}
	if len(ids) == 0 {
		return nil
	}
	_, err = k.store.LockPipelineRunTreesScoped(ctx, project, lo.Uniq(ids))
	return err
}

// LockReplayLimits implements runs.BulkLocks.
func (k *RunKind) LockReplayLimits(ctx context.Context, project store.ProjectScope, pipelineRunIDs []string) error {
	found, err := k.store.GetPipelineRunsByIDsScoped(ctx, project, pipelineRunIDs)
	if err != nil {
		return err
	}
	return lockReplayLimits(ctx, k.store, project, lo.Values(found))
}

func (k *RunKind) replay(ctx context.Context, run runs.Ref, req runs.ReplayRequest) (*domain.PipelineRun, error) {
	switch req.From {
	case runs.ReplayFromStart:
		return k.engine.ReplayPipelineRun(ctx, run.ID)
	case runs.ReplayFromUnfinished:
		return k.engine.RetryPipelineRun(ctx, run.ID)
	case runs.ReplayFromStep:
		// A step the run does not have is store.ErrPipelineStepRunNotFound.
		step, err := k.store.GetStepRunByPipelineRunAndRefScoped(ctx, run.Project, run.ID, req.Step)
		if err != nil {
			return nil, err
		}
		if step == nil {
			return nil, store.ErrPipelineStepRunNotFound
		}
		return k.engine.ReplayPipelineSteps(ctx, run.ID, req.Step)
	default:
		return nil, runs.ErrNotSupportedByKind
	}
}

// owners returns the pipeline runs whose steps the job runs execute. It takes no lock: the step of a job run and the
// pipeline run of a step never change.
func (k *RunKind) owners(ctx context.Context, project store.ProjectScope, jobRunIDs []string) ([]string, error) {
	if len(jobRunIDs) == 0 {
		return nil, nil
	}
	jobRuns, err := k.store.GetRunsByIDsScoped(ctx, project, jobRunIDs)
	if err != nil {
		return nil, err
	}
	stepIDs := lo.FilterMap(lo.Values(jobRuns), func(run *domain.JobRun, _ int) (string, bool) {
		return run.PipelineStepRunID, run.PipelineStepRunID != ""
	})
	if len(stepIDs) == 0 {
		return nil, nil
	}
	steps, err := k.store.ListPipelineStepRunsByIDsScoped(ctx, project, stepIDs)
	if err != nil {
		return nil, err
	}
	return lo.Uniq(lo.Map(steps, func(step domain.PipelineStepRun, _ int) string { return step.PipelineRunID })), nil
}
