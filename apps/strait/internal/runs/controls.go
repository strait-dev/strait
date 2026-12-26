package runs

import (
	"context"
	"errors"
	"fmt"
	"unicode/utf8"

	"github.com/samber/lo"

	"strait/internal/domain"
	"strait/internal/store"
)

// ControlStore finds runs of every kind and holds the transaction of a bulk request.
type ControlStore interface {
	GetRunsByIDsScoped(ctx context.Context, scope store.TenantScope, ids []string) (map[string]*domain.JobRun, error)
	IsWorkflowRun(ctx context.Context, scope store.TenantScope, runID string) (bool, error)
	ListHiddenRunIDs(ctx context.Context, scope store.TenantScope, ids []string) ([]string, error)
	GetPipelineRunsByIDsScoped(ctx context.Context, scope store.ProjectScope, ids []string) (map[string]*domain.PipelineRun, error)
	HasRateLimitedJob(ctx context.Context, scope store.ProjectScope, runIDs []string) (bool, error)
	LockDeadLetterRuns(ctx context.Context, scope store.ProjectScope, runIDs []string) error
	RunInTx(ctx context.Context, fn func(ctx context.Context, q *store.Queries) error) error
}

var _ ControlStore = (*store.Queries)(nil)

// ControlsConfig is what Controls needs. Every field is required.
type ControlsConfig struct {
	// Store and the stores of the kinds route their statements into the transaction of the context
	// (store.NewWithContextRouting). A kind on a store that does not would wait for the locks of its own request.
	Store ControlStore
	Jobs  Kind
	// Pipelines and Workflows are the adapters of those modules.
	Pipelines, Workflows Kind
	Locks                BulkLocks
	Quotas               QuotaReader
	// ReachesPipelineRun reports whether a caller bound to an environment may act on a pipeline run of its
	// project. It is asked only for a scope of one environment.
	ReachesPipelineRun func(ctx context.Context, scope store.TenantScope, run *domain.PipelineRun) (bool, error)
}

// Controls cancels, pauses, resumes and replays runs of every kind: it finds the run in the scope of the caller and
// calls its kind. A run outside the scope, a hidden one and a missing one are all ErrRunNotFound.
type Controls struct {
	cfg   ControlsConfig
	kinds map[domain.RunKind]Kind
}

// NewControls returns the controls of runs.
func NewControls(cfg ControlsConfig) (*Controls, error) {
	if cfg.Store == nil || cfg.Jobs == nil || cfg.Pipelines == nil || cfg.Workflows == nil || cfg.Locks == nil ||
		cfg.Quotas == nil || cfg.ReachesPipelineRun == nil {
		return nil, errors.New("run controls need a store, the three kinds, the bulk locks, quotas and a reach check")
	}
	return &Controls{cfg: cfg, kinds: map[domain.RunKind]Kind{
		domain.RunKindJob:      cfg.Jobs,
		domain.RunKindPipeline: cfg.Pipelines,
		domain.RunKindWorkflow: cfg.Workflows,
	}}, nil
}

// Find returns the run of the scope. runID is a UUID in its usual lower case form, as everywhere in Controls.
func (c *Controls) Find(ctx context.Context, scope store.TenantScope, runID string) (Ref, error) {
	found, err := c.findAll(ctx, scope, []string{runID})
	if err != nil {
		return Ref{}, err
	}
	ref, ok := found[runID]
	if !ok {
		return Ref{}, ErrRunNotFound
	}
	return ref, nil
}

// Cancel cancels a run and what is unfinished below it. The cancel of a canceled run succeeds and changes nothing
// but what was left below it; any other ended run is an *InvalidStatusError.
func (c *Controls) Cancel(ctx context.Context, scope store.TenantScope, runID string, by Request) (Outcome, error) {
	if utf8.RuneCountInString(by.Reason) > MaxReasonLen {
		return Outcome{}, ErrReasonTooLong
	}
	run, kind, err := c.find(ctx, scope, runID)
	if err != nil {
		return Outcome{}, err
	}
	return kind.Cancel(ctx, run, by)
}

// Pause pauses a run. A running workflow run is paused when its call ends, and Outcome.PauseRequested says so.
func (c *Controls) Pause(ctx context.Context, scope store.TenantScope, runID string, by Request) (Outcome, error) {
	run, kind, err := c.find(ctx, scope, runID)
	if err != nil {
		return Outcome{}, err
	}
	return kind.Pause(ctx, run, by)
}

// Resume resumes a paused run.
func (c *Controls) Resume(ctx context.Context, scope store.TenantScope, runID string, by Request) (Outcome, error) {
	run, kind, err := c.find(ctx, scope, runID)
	if err != nil {
		return Outcome{}, err
	}
	return kind.Resume(ctx, run, by)
}

// Replay makes a new run linked to one that has ended. A run that has not is an *InvalidStatusError: nothing puts a
// live run back in the queue.
func (c *Controls) Replay(ctx context.Context, scope store.TenantScope, runID string, req ReplayRequest) (Replay, error) {
	if err := req.Validate(); err != nil {
		return Replay{}, err
	}
	run, _, err := c.find(ctx, scope, runID)
	if err != nil {
		return Replay{}, err
	}
	return c.replay(ctx, run, req)
}

func (c *Controls) replay(ctx context.Context, run Ref, req ReplayRequest) (Replay, error) {
	kind, ok := c.kinds[run.Kind]
	if !ok {
		return Replay{}, ErrNotSupportedByKind
	}
	if !run.Status.IsFinal() {
		return Replay{}, &InvalidStatusError{Status: run.Status, Operation: OperationReplay}
	}
	if run.Kind != domain.RunKindJob && (req.Version != 0 || req.Checkpoint != 0) {
		return Replay{}, ErrNotSupportedByKind
	}
	return kind.Replay(ctx, run, req)
}

func (c *Controls) find(ctx context.Context, scope store.TenantScope, runID string) (Ref, Kind, error) {
	run, err := c.Find(ctx, scope, runID)
	if err != nil {
		return Ref{}, nil, err
	}
	kind, ok := c.kinds[run.Kind]
	if !ok {
		return Ref{}, nil, ErrNotSupportedByKind
	}
	return run, kind, nil
}

// findAll returns the runs of the scope among ids, by id.
func (c *Controls) findAll(ctx context.Context, scope store.TenantScope, ids []string) (map[string]Ref, error) {
	if scope == nil {
		return nil, errors.New("find runs: no scope")
	}
	project, err := store.NewProjectScope(scope.ProjectID())
	if err != nil {
		return nil, fmt.Errorf("find runs: %w", err)
	}
	found := make(map[string]Ref, len(ids))
	runs, err := c.visibleRuns(ctx, scope, ids)
	if err != nil {
		return nil, err
	}
	for id, run := range runs {
		workflow, err := c.cfg.Store.IsWorkflowRun(ctx, scope, id)
		if err != nil {
			return nil, fmt.Errorf("find runs: %w", err)
		}
		kind := domain.RunKindJob
		if workflow {
			kind = domain.RunKindWorkflow
		}
		found[id] = Ref{ID: id, Kind: kind, TargetID: run.JobID, Status: run.Status, Scope: scope, Project: project}
	}

	rest := lo.Reject(ids, func(id string, _ int) bool { return runs[id] != nil })
	if err := c.findPipelineRuns(ctx, scope, project, rest, found); err != nil {
		return nil, err
	}
	return found, nil
}

// findPipelineRuns adds to found the pipeline runs among ids that the caller may act on.
func (c *Controls) findPipelineRuns(ctx context.Context, scope store.TenantScope, project store.ProjectScope, ids []string, found map[string]Ref) error {
	if len(ids) == 0 {
		return nil
	}
	pipelineRuns, err := c.cfg.Store.GetPipelineRunsByIDsScoped(ctx, project, ids)
	if err != nil {
		return fmt.Errorf("find pipeline runs: %w", err)
	}
	for id, run := range pipelineRuns {
		reached := scope == store.TenantScope(project)
		if !reached {
			if reached, err = c.cfg.ReachesPipelineRun(ctx, scope, run); err != nil {
				return fmt.Errorf("check the environment of a pipeline run: %w", err)
			}
		}
		if reached {
			found[id] = Ref{
				ID: id, Kind: domain.RunKindPipeline, TargetID: run.PipelineID,
				Status: domain.RunStateName(run.Status), Scope: scope, Project: project,
			}
		}
	}
	return nil
}

// visibleRuns returns the runs of the scope that are no pipeline runs, without the dead letters that are hidden.
func (c *Controls) visibleRuns(ctx context.Context, scope store.TenantScope, ids []string) (map[string]*domain.JobRun, error) {
	runs, err := c.cfg.Store.GetRunsByIDsScoped(ctx, scope, ids)
	if err != nil {
		return nil, fmt.Errorf("find runs: %w", err)
	}
	dead := lo.Keys(lo.PickBy(runs, func(_ string, run *domain.JobRun) bool { return run.Status.IsDeadLetter() }))
	if len(dead) == 0 {
		return runs, nil
	}
	hidden, err := c.cfg.Store.ListHiddenRunIDs(ctx, scope, dead)
	if err != nil {
		return nil, fmt.Errorf("find hidden runs: %w", err)
	}
	return lo.OmitByKeys(runs, hidden), nil
}
