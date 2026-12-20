package workflows

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"time"

	"github.com/samber/lo"

	"strait/internal/domain"
	"strait/internal/runs"
	"strait/internal/store"
)

// RunKindStore is what controlling workflow runs reads and writes.
type RunKindStore interface {
	ControlStore
	ReplayStore
	GetRunScoped(ctx context.Context, scope store.TenantScope, id string) (*domain.JobRun, error)
	IsWorkflowCleanupRun(ctx context.Context, scope store.TenantScope, runID string) (bool, error)
	WorkflowTriggerTarget(ctx context.Context, scope store.TenantScope, workflowID, slug, key string) (store.WorkflowTriggerTarget, error)
	GetWorkflow(ctx context.Context, scope store.TenantScope, workflowID, slug string) (*domain.Workflow, error)
	CancelDescendantsOfRunsScoped(ctx context.Context, scope store.TenantScope, parentIDs []string, finishedAt time.Time, reason string) (store.CanceledDescendants, error)
	WithTx(ctx context.Context, fn func(context.Context, store.DBTX) error) error
}

var _ RunKindStore = (*store.Queries)(nil)

// TreeCanceler cancels a workflow run with the runs below it, which may be in other projects.
type TreeCanceler interface {
	runs.TreeLocker
	// CancelWorkflowRunTree is store.Queries.CancelWorkflowRun that also returns the jobs of the runs it canceled
	// below the run, each once.
	CancelWorkflowRunTree(ctx context.Context, scope store.TenantScope, runID, reason string, now time.Time) (store.WorkflowRunControl, []string, error)
}

// DependentReleaser queues the runs that wait only for one of the jobs, once the current transaction has committed. The
// step callback of pipelines is it.
type DependentReleaser interface {
	ReleaseDependents(ctx context.Context, jobIDs ...string)
}

// RunKindConfig is what a RunKind needs. Announce may be nil, and every other field is required.
type RunKindConfig struct {
	// Store routes statements into the transaction of the context (store.NewWithContextRouting).
	Store RunKindStore
	// Trees is on the same database handle as Store.
	Trees      TreeCanceler
	Dependents DependentReleaser
	// Announce sends the ready event of a run that a resume queues (NewControls).
	Announce store.WorkflowQueuedAnnouncer
	// Create is the trigger of workflow runs in the transaction of a replay (store.WorkflowReplayRunCreator).
	Create store.WorkflowRunCreator
	// Admission and Quotas hold the limits of the project for a replay, as for a trigger.
	Admission runs.Admission
	Quotas    runs.QuotaReader
}

// RunKind controls workflow runs for the runs module.
type RunKind struct {
	cfg      RunKindConfig
	controls *Controls
	replays  *Replays
}

var _ runs.Kind = (*RunKind)(nil)

// NewRunKind returns the kind of workflow runs.
func NewRunKind(cfg RunKindConfig) (*RunKind, error) {
	if cfg.Store == nil || cfg.Trees == nil || cfg.Dependents == nil || cfg.Create == nil || cfg.Admission.Store == nil || cfg.Quotas == nil {
		return nil, errors.New("the kind of workflow runs needs a store, the cancel of run trees, the release of dependents, the run creator, an admission and quotas")
	}
	replays, err := NewReplays(cfg.Store, cfg.Create)
	if err != nil {
		return nil, err
	}
	return &RunKind{cfg: cfg, controls: NewControls(cfg.Store, cfg.Announce), replays: replays}, nil
}

// Cancel implements runs.Kind. It locks the run with every run below it before it moves the first one, as the cancel of
// a job run does (specs/lockorder, CancelLocksTreeFirst).
func (k *RunKind) Cancel(ctx context.Context, run runs.Ref, by runs.Request) (runs.Outcome, error) {
	var out runs.Outcome
	err := k.cfg.Store.WithTx(ctx, func(ctx context.Context, _ store.DBTX) error {
		if err := k.cfg.Trees.LockRunTreesToCancel(ctx, run.Project, []string{run.ID}); err != nil {
			return fmt.Errorf("lock workflow run to cancel: %w", err)
		}
		canceled, jobIDs, err := k.cancelLocked(ctx, run, by)
		if err != nil {
			return err
		}
		out = canceled
		k.release(ctx, jobIDs)
		return nil
	})
	if err != nil {
		return runs.Outcome{}, err
	}
	return out, nil
}

// CancelAll implements runs.Kind.
func (k *RunKind) CancelAll(ctx context.Context, list []runs.Ref, by runs.Request) error {
	var jobIDs []string
	for _, run := range list {
		_, below, err := k.cancelLocked(ctx, run, by)
		if err != nil {
			return err
		}
		jobIDs = append(jobIDs, below...)
	}
	k.release(ctx, jobIDs)
	return nil
}

// Pause implements runs.Kind.
func (k *RunKind) Pause(ctx context.Context, run runs.Ref, _ runs.Request) (runs.Outcome, error) {
	control, err := k.controls.Pause(ctx, run.Scope, run.ID)
	if err != nil {
		return runs.Outcome{}, controlError(control, runs.OperationPause, err)
	}
	return controlOutcome(run, control), nil
}

// Resume implements runs.Kind.
func (k *RunKind) Resume(ctx context.Context, run runs.Ref, _ runs.Request) (runs.Outcome, error) {
	control, err := k.controls.Resume(ctx, run.Scope, run.ID)
	if err != nil {
		return runs.Outcome{}, controlError(control, runs.OperationResume, err)
	}
	return controlOutcome(run, control), nil
}

func controlOutcome(run runs.Ref, control store.WorkflowRunControl) runs.Outcome {
	return runs.Outcome{
		RunID: run.ID, Kind: domain.RunKindWorkflow, TargetID: run.TargetID, From: control.From, To: control.To,
		Changed: control.Changed, PauseRequested: control.PauseRequested, Below: control.Children,
	}
}

// controlError names the status that refused a control, which the store reads under the lock of the run.
func controlError(control store.WorkflowRunControl, operation runs.Operation, err error) error {
	if errors.Is(err, store.ErrWorkflowRunFinal) || errors.Is(err, store.ErrWorkflowRunNotPaused) {
		return &runs.InvalidStatusError{Status: control.From, Operation: operation}
	}
	return err
}

// Replay implements runs.Kind. The new run starts from the beginning, on the version of the workflow that is current
// now. A cleanup run is not replayed: it
// works on the journal of its parent, and a run of the workflow with its input would do the work of the parent again.
func (k *RunKind) Replay(ctx context.Context, run runs.Ref, req runs.ReplayRequest) (runs.Replay, error) {
	if req.From != runs.ReplayFromStart {
		return runs.Replay{}, runs.ErrNotSupportedByKind
	}
	cleanup, err := k.cfg.Store.IsWorkflowCleanupRun(ctx, run.Scope, run.ID)
	if err != nil {
		return runs.Replay{}, fmt.Errorf("replay workflow run: %w", err)
	}
	if cleanup {
		return runs.Replay{}, fmt.Errorf("%w: a cleanup run is not replayed", runs.ErrNotSupportedByKind)
	}
	id, err := k.replay(ctx, run, store.WorkflowReplayRequest{CreatedBy: req.CreatedBy, Metadata: req.Metadata})
	if err != nil {
		return runs.Replay{}, replayRefusal(fmt.Errorf("replay workflow run: %w", err))
	}
	return runs.Replay{
		RunID: id, Kind: domain.RunKindWorkflow, TargetID: run.TargetID,
		OriginalID: run.ID, From: run.Status,
	}, nil
}

// cancelLocked cancels a run whose tree is locked, and returns the jobs of the runs it canceled below it.
func (k *RunKind) cancelLocked(ctx context.Context, run runs.Ref, by runs.Request) (runs.Outcome, []string, error) {
	now := time.Now()
	control, jobIDs, err := k.cfg.Trees.CancelWorkflowRunTree(ctx, run.Scope, run.ID, by.CancelReason(), now)
	if err != nil {
		return runs.Outcome{}, nil, controlError(control, runs.OperationCancel, err)
	}
	out := controlOutcome(run, control)
	if control.Changed {
		return out, jobIDs, nil
	}
	// A cancel ends a run with the runs below it. What another end left below a canceled one ends here.
	below, err := k.cfg.Store.CancelDescendantsOfRunsScoped(ctx, run.Project, []string{run.ID}, now, "parent run canceled")
	if err != nil {
		return runs.Outcome{}, nil, fmt.Errorf("cancel runs below a canceled workflow run: %w", err)
	}
	out.Below = below.Count
	return out, below.JobIDs, nil
}

// release queues what waits for the jobs once the transaction of ctx has committed, and so holds none of its locks then.
func (k *RunKind) release(ctx context.Context, jobIDs []string) {
	if len(jobIDs) == 0 {
		return
	}
	store.AfterCommit(ctx, func(ctx context.Context) {
		k.cfg.Dependents.ReleaseDependents(ctx, lo.Uniq(jobIDs)...)
	})
}

// replay makes the new run in one transaction, or in a savepoint of the one ctx carries.
func (k *RunKind) replay(ctx context.Context, run runs.Ref, by store.WorkflowReplayRequest) (id string, err error) {
	_, nested := store.TxFromContext(ctx)
	err = k.cfg.Store.WithTx(ctx, func(ctx context.Context, tx store.DBTX) error {
		if run.Status.IsDeadLetter() {
			replay, err := k.replays.ReplayFor(ctx, run.Scope, run.ID, by, k.admit)
			if err != nil {
				return err
			}
			if !replay.Created {
				return &runs.AlreadyReplayedError{ReplayID: replay.RunID}
			}
			id = replay.RunID
		} else {
			made, err := k.replayEnded(ctx, tx, run, by)
			if err != nil {
				return err
			}
			id = made
		}
		if nested {
			// The timeouts of the admission would hold for the rest of the caller's transaction.
			return store.ResetAdmissionTimeouts(ctx, tx)
		}
		return nil
	})
	return id, err
}

// replayEnded makes the replay of a run that ended and is no dead letter, in the transaction tx. It takes the locks
// of a trigger in their order: the admission lock, the project and the workflow.
func (k *RunKind) replayEnded(ctx context.Context, tx store.DBTX, run runs.Ref, by store.WorkflowReplayRequest) (string, error) {
	original, err := k.cfg.Store.GetRunScoped(ctx, run.Scope, run.ID)
	if err != nil {
		return "", err
	}
	if !original.Status.IsFinal() {
		return "", &runs.InvalidStatusError{Status: original.Status, Operation: runs.OperationReplay}
	}
	if err := k.admit(ctx, tx, original.ProjectID); err != nil {
		return "", err
	}
	target, err := k.cfg.Store.WorkflowTriggerTarget(ctx, run.Scope, original.JobID, "", "")
	if err != nil {
		return "", err
	}
	// The environment of a workflow never changes, and its runs have it.
	workflow, err := k.cfg.Store.GetWorkflow(ctx, run.Scope, original.JobID, "")
	if err != nil {
		return "", err
	}
	source := store.WorkflowReplaySource{
		RunID: original.ID, ProjectID: original.ProjectID, EnvironmentID: workflow.EnvironmentID,
		WorkflowID: original.JobID, VersionID: target.VersionID,
		Payload: original.Payload, PayloadRef: original.PayloadRef,
		Priority: original.Priority, ConcurrencyKey: original.ConcurrencyKey,
		CreatedBy: by.CreatedBy, Metadata: maps.Clone(by.Metadata),
	}
	if len(original.Tags) > 0 {
		if source.Tags, err = json.Marshal(original.Tags); err != nil {
			return "", fmt.Errorf("encode tags: %w", err)
		}
	}
	return k.cfg.Create(ctx, tx, source)
}

// admit holds the limits of the project for a replay: the daily cost budget and the run quotas.
func (k *RunKind) admit(ctx context.Context, tx store.DBTX, projectID string) error {
	quota, err := k.cfg.Quotas(ctx, projectID)
	if err != nil {
		return fmt.Errorf("load project quota: %w", err)
	}
	if err := k.cfg.Admission.CheckCostBudget(ctx, projectID, quota); err != nil {
		return err
	}
	return k.cfg.Admission.GuardProject(ctx, tx, projectID, quota)
}

// replayRefusal gives a workflow that takes no new run the error the other kinds have for it.
func replayRefusal(err error) error {
	for _, refusal := range []error{store.ErrWorkflowNotReplayable, store.ErrWorkflowDisabled, store.ErrWorkflowNotFound} {
		if errors.Is(err, refusal) {
			return fmt.Errorf("%w: %w", runs.ErrReplayTargetDisabled, err)
		}
	}
	return err
}
