package access

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"

	"strait/internal/domain"
	"strait/internal/store"
)

// StartTargetStore reads what a job or pipeline would run.
type StartTargetStore interface {
	GetJob(ctx context.Context, id string) (*domain.Job, error)
	GetPipeline(ctx context.Context, id string) (*domain.Pipeline, error)
	ListStepsByPipelineVersionScoped(ctx context.Context, scope store.ProjectScope, pipelineID string, version int) ([]domain.PipelineStep, error)
	GetLatestPipelineCanary(ctx context.Context, scope store.ProjectScope, pipelineID string) (*domain.CanaryDeployment, error)
}

// StartTargetBatchStore is the optional batch reader a StartTargetStore may
// implement. CheckPipelineRuns uses it to read the pipelines, steps, jobs and
// canaries of many runs in a few statements, then evaluates the same rules in
// memory.
type StartTargetBatchStore interface {
	GetPipelinesByIDsScoped(ctx context.Context, scope store.ProjectScope, ids []string) (map[string]*domain.Pipeline, error)
	GetJobsByIDsScoped(ctx context.Context, scope store.ProjectScope, ids []string) (map[string]*domain.Job, error)
	ListStepsByPipelineVersionsScoped(ctx context.Context, scope store.ProjectScope, refs []store.PipelineVersionRef) (map[store.PipelineVersionRef][]domain.PipelineStep, error)
	GetLatestPipelineCanariesScoped(ctx context.Context, scope store.ProjectScope, pipelineIDs []string) (map[string]*domain.CanaryDeployment, error)
}

// StartTargets decides what an environment-scoped key may start, change, or
// wire up to start.
type StartTargets struct {
	Store StartTargetStore
}

// CheckEnvironment refuses, with ErrForbidden, a target that would run anything
// outside the actor's environment. An actor bound to no environment is not
// checked.
//
// A job is in its own environment. A pipeline pinned to another environment is
// refused. Any other one is in the actor's environment only when it runs at least
// one job and every job it can run is there: step and compensation jobs of every
// version a start can pick, and the same for its sub-pipelines. A missing target
// is refused. A lookup that fails is ErrUnavailable.
func (t StartTargets) CheckEnvironment(ctx context.Context, actor Actor, targetType, targetID string) error {
	if actor.EnvironmentID == "" {
		return nil
	}
	walk := t.walk(actor)
	switch targetType {
	case "job":
		return walk.job(ctx, targetID)
	case "pipeline":
		if err := walk.pipeline(ctx, targetID); err != nil {
			return err
		}
		return walk.requireJob()
	default:
		return startOutsideEnvironment()
	}
}

// CheckRunEnvironment is CheckEnvironment for one version of a pipeline: acting
// on a run, which keeps the version it started with, and routing traffic to a
// version. Sub-pipelines are read as they are now.
func (t StartTargets) CheckRunEnvironment(ctx context.Context, actor Actor, pipelineID string, version int) error {
	if actor.EnvironmentID == "" {
		return nil
	}
	walk := t.walk(actor)
	wf, err := walk.store.GetPipeline(ctx, pipelineID)
	switch {
	case errors.Is(err, store.ErrPipelineNotFound):
		return startOutsideEnvironment()
	case err != nil:
		return startCheckFailed(fmt.Errorf("get pipeline %s: %w", pipelineID, err))
	case wf == nil || outside(wf.EnvironmentID, actor.EnvironmentID):
		return startOutsideEnvironment()
	}
	project, err := store.NewProjectScope(wf.ProjectID)
	if err != nil {
		return startCheckFailed(fmt.Errorf("scope pipeline %s: %w", pipelineID, err))
	}
	if err := walk.versions(ctx, project, pipelineID, version); err != nil {
		return err
	}
	return walk.requireJob()
}

// CheckPipelineRead refuses an environment-bound actor a read of a pipeline
// outside its environment. A pipeline pinned to the actor's environment is
// readable whatever it runs; any other one must pass CheckEnvironment.
func (t StartTargets) CheckPipelineRead(ctx context.Context, actor Actor, pipelineID string) error {
	if actor.EnvironmentID == "" {
		return nil
	}
	wf, err := t.Store.GetPipeline(ctx, pipelineID)
	switch {
	case errors.Is(err, store.ErrPipelineNotFound):
		return startOutsideEnvironment()
	case err != nil:
		return startCheckFailed(fmt.Errorf("get pipeline %s: %w", pipelineID, err))
	case wf != nil && wf.EnvironmentID == actor.EnvironmentID:
		return nil
	}
	return t.CheckEnvironment(ctx, actor, "pipeline", pipelineID)
}

// CheckPipelineRun is CheckRunEnvironment for an action on a run, which a run
// pinned to another environment refuses.
func (t StartTargets) CheckPipelineRun(ctx context.Context, actor Actor, run *domain.PipelineRun) error {
	if actor.EnvironmentID == "" {
		return nil
	}
	if outside(run.EnvironmentID, actor.EnvironmentID) {
		return startOutsideEnvironment()
	}
	return t.CheckRunEnvironment(ctx, actor, run.PipelineID, run.PipelineVersion)
}

// CheckPipelineRunRead is CheckPipelineRun for a read: a run pinned to the
// actor's environment is readable whatever its pipeline runs now.
func (t StartTargets) CheckPipelineRunRead(ctx context.Context, actor Actor, run *domain.PipelineRun) error {
	if actor.EnvironmentID != "" && run.EnvironmentID == actor.EnvironmentID {
		return nil
	}
	return t.CheckPipelineRun(ctx, actor, run)
}

// CheckRunRead is CheckPipelineRunRead for a run of any kind, and refuses a run of another kind that is outside the
// actor's environment. store.GetRunOfAnyKind asks for it for a pipeline run that is pinned to no environment.
func (t StartTargets) CheckRunRead(ctx context.Context, actor Actor, run *domain.Run) error {
	if actor.EnvironmentID == "" || run.EnvironmentID == actor.EnvironmentID {
		return nil
	}
	if run.Kind != domain.RunKindPipeline {
		return startOutsideEnvironment()
	}
	return t.CheckPipelineRun(ctx, actor, &domain.PipelineRun{
		ID: run.ID, PipelineID: run.Target.ID, PipelineVersion: run.Target.Version,
		ProjectID: run.ProjectID, EnvironmentID: run.EnvironmentID,
	})
}

// CheckPipelineRuns is CheckPipelineRun for several runs, one result per run in
// input order. When the store supports batch reads, the pipelines, version step
// sets, jobs and canaries the checks need are loaded once and the same walks
// are evaluated in memory, so each rule and refusal is the one CheckPipelineRun
// gives. A batch read that fails falls back to the single-run checks, which
// report the same per-run refusal or error.
func (t StartTargets) CheckPipelineRuns(ctx context.Context, scope store.ProjectScope, actor Actor, runs []*domain.PipelineRun) []error {
	results := make([]error, len(runs))
	if len(runs) == 0 || actor.EnvironmentID == "" {
		return results
	}
	targets := t
	if prefetched, ok := t.prefetchPipelineRuns(ctx, scope, actor, runs); ok {
		targets.Store = prefetched
	}
	// The single checks share the prefetched store, so a failure inside one
	// check falls back only the reads it needs.
	return checkPipelineRunsWith(ctx, actor, targets, runs)
}

func checkPipelineRunsWith(ctx context.Context, actor Actor, targets StartTargets, runs []*domain.PipelineRun) []error {
	cache := make(map[pipelineRunCheckKey]error, len(runs))
	results := make([]error, len(runs))
	for i, run := range runs {
		if run == nil {
			results[i] = startOutsideEnvironment()
			continue
		}
		key := pipelineRunCheckKey{pipelineID: run.PipelineID, version: run.PipelineVersion, runEnvironment: run.EnvironmentID}
		checkErr, seen := cache[key]
		if !seen {
			checkErr = targets.CheckPipelineRun(ctx, actor, run)
			cache[key] = checkErr
		}
		results[i] = checkErr
	}
	return results
}

type pipelineRunCheckKey struct {
	pipelineID     string
	version        int
	runEnvironment string
}

// prefetchPipelineRuns loads the closure of the runs' checks with batch reads.
// It reports false when the store has no batch reader or a read fails, so the
// caller falls back to the single-run checks.
//
//nolint:cyclop,gocognit,gocyclo,maintidx,funcorder // The closure walk keeps each batch read in one place.
func (t StartTargets) prefetchPipelineRuns(ctx context.Context, scope store.ProjectScope, actor Actor, runs []*domain.PipelineRun) (*startTargetPrefetch, bool) {
	batch, ok := t.Store.(StartTargetBatchStore)
	if !ok || scope.ProjectID() == "" {
		return nil, false
	}
	pendingPipelines := make(map[string]struct{})
	pendingSteps := make(map[store.PipelineVersionRef]struct{})
	for _, run := range runs {
		if run == nil || outside(run.EnvironmentID, actor.EnvironmentID) {
			continue
		}
		pendingPipelines[run.PipelineID] = struct{}{}
		pendingSteps[store.PipelineVersionRef{PipelineID: run.PipelineID, Version: run.PipelineVersion}] = struct{}{}
	}
	prefetched := &startTargetPrefetch{
		pipelines: make(map[string]*domain.Pipeline),
		steps:     make(map[store.PipelineVersionRef][]domain.PipelineStep),
		canaries:  make(map[string]*domain.CanaryDeployment),
		jobs:      make(map[string]*domain.Job),
	}
	loadedPipelines := make(map[string]bool)
	loadedSteps := make(map[store.PipelineVersionRef]bool)
	loadedJobs := make(map[string]bool)
	pendingCanaries := make(map[string]struct{})
	pendingJobs := make(map[string]struct{})
	pendingSub := make(map[string]struct{})
	subHandled := make(map[string]bool)

	for {
		progressed := false
		if len(pendingPipelines) > 0 {
			ids := slices.Sorted(maps.Keys(pendingPipelines))
			loaded, err := batch.GetPipelinesByIDsScoped(ctx, scope, ids)
			if err != nil {
				return nil, false
			}
			for _, id := range ids {
				loadedPipelines[id] = true
				if wf := loaded[id]; wf != nil {
					prefetched.pipelines[id] = wf
				}
			}
			pendingPipelines = make(map[string]struct{})
			progressed = true
		}
		if len(pendingSteps) > 0 { //nolint:nestif // the closure walk collects sub-pipeline inputs in one place
			refs := slices.SortedFunc(maps.Keys(pendingSteps), func(a, b store.PipelineVersionRef) int {
				if a.PipelineID != b.PipelineID {
					if a.PipelineID < b.PipelineID {
						return -1
					}
					return 1
				}
				return a.Version - b.Version
			})
			loaded, err := batch.ListStepsByPipelineVersionsScoped(ctx, scope, refs)
			if err != nil {
				return nil, false
			}
			for _, ref := range refs {
				loadedSteps[ref] = true
				steps := loaded[ref]
				prefetched.steps[ref] = steps
				for i := range steps {
					step := &steps[i]
					for _, jobID := range []string{step.JobID, step.CompensationJobID} {
						if jobID != "" && !loadedJobs[jobID] {
							pendingJobs[jobID] = struct{}{}
						}
					}
					if sub := step.SubPipelineID; sub != "" {
						if !loadedPipelines[sub] {
							pendingPipelines[sub] = struct{}{}
						}
						pendingSub[sub] = struct{}{}
					}
				}
			}
			pendingSteps = make(map[store.PipelineVersionRef]struct{})
			progressed = true
		}
		for sub := range pendingSub {
			if !loadedPipelines[sub] {
				continue
			}
			delete(pendingSub, sub)
			if subHandled[sub] {
				continue
			}
			subHandled[sub] = true
			pendingCanaries[sub] = struct{}{}
			progressed = true
		}
		if len(pendingCanaries) > 0 {
			ids := slices.Sorted(maps.Keys(pendingCanaries))
			loaded, err := batch.GetLatestPipelineCanariesScoped(ctx, scope, ids)
			if err != nil {
				return nil, false
			}
			for _, id := range ids {
				if canary := loaded[id]; canary != nil {
					prefetched.canaries[id] = canary
				}
				wf := prefetched.pipelines[id]
				if wf == nil {
					continue
				}
				for _, version := range routedStartVersions(wf.Version, prefetched.canaries[id]) {
					ref := store.PipelineVersionRef{PipelineID: id, Version: version}
					if !loadedSteps[ref] {
						pendingSteps[ref] = struct{}{}
					}
				}
			}
			pendingCanaries = make(map[string]struct{})
			progressed = true
		}
		if len(pendingJobs) > 0 {
			ids := slices.Sorted(maps.Keys(pendingJobs))
			loaded, err := batch.GetJobsByIDsScoped(ctx, scope, ids)
			if err != nil {
				return nil, false
			}
			for _, id := range ids {
				loadedJobs[id] = true
				if job := loaded[id]; job != nil {
					prefetched.jobs[id] = job
				}
			}
			pendingJobs = make(map[string]struct{})
			progressed = true
		}
		if !progressed {
			break
		}
	}
	return prefetched, true
}

// startTargetPrefetch holds what the batch reads of a check loaded.
type startTargetPrefetch struct {
	pipelines map[string]*domain.Pipeline
	steps     map[store.PipelineVersionRef][]domain.PipelineStep
	canaries  map[string]*domain.CanaryDeployment
	jobs      map[string]*domain.Job
}

func (p *startTargetPrefetch) GetJob(_ context.Context, id string) (*domain.Job, error) {
	if job, ok := p.jobs[id]; ok && job != nil {
		return job, nil
	}
	return nil, store.ErrJobNotFound
}

func (p *startTargetPrefetch) GetPipeline(_ context.Context, id string) (*domain.Pipeline, error) {
	if wf, ok := p.pipelines[id]; ok && wf != nil {
		return wf, nil
	}
	return nil, store.ErrPipelineNotFound
}

func (p *startTargetPrefetch) ListStepsByPipelineVersionScoped(_ context.Context, _ store.ProjectScope, pipelineID string, version int) ([]domain.PipelineStep, error) {
	return p.steps[store.PipelineVersionRef{PipelineID: pipelineID, Version: version}], nil
}

func (p *startTargetPrefetch) GetLatestPipelineCanary(_ context.Context, _ store.ProjectScope, pipelineID string) (*domain.CanaryDeployment, error) {
	if canary, ok := p.canaries[pipelineID]; ok && canary != nil {
		return canary, nil
	}
	return nil, domain.ErrCanaryNotFound
}

// outside reports a row pinned to an environment other than environmentID.
func outside(rowEnvironmentID, environmentID string) bool {
	return rowEnvironmentID != "" && rowEnvironmentID != environmentID
}

// CheckStepsEnvironment is CheckEnvironment for steps about to be saved as a
// pipeline's definition.
func (t StartTargets) CheckStepsEnvironment(ctx context.Context, actor Actor, steps []domain.PipelineStep) error {
	if actor.EnvironmentID == "" {
		return nil
	}
	walk := t.walk(actor)
	for i := range steps {
		if err := walk.step(ctx, &steps[i]); err != nil {
			return err
		}
	}
	return walk.requireJob()
}

func (t StartTargets) walk(actor Actor) *startWalk {
	return &startWalk{store: t.Store, environmentID: actor.EnvironmentID, seen: map[string]bool{}, jobs: map[string]bool{}}
}

type startWalk struct {
	store         StartTargetStore
	environmentID string
	// seen holds the pipelines already walked, so a cycle ends.
	seen map[string]bool
	// jobs holds the jobs already found in the environment, so each is read once.
	jobs map[string]bool
}

// requireJob refuses a pipeline that runs no job: nothing places it in an
// environment, so it takes a key of the whole project.
func (w *startWalk) requireJob() error {
	if len(w.jobs) == 0 {
		return startOutsideEnvironment()
	}
	return nil
}

func (w *startWalk) job(ctx context.Context, id string) error {
	if w.jobs[id] {
		return nil
	}
	job, err := w.store.GetJob(ctx, id)
	switch {
	case errors.Is(err, store.ErrJobNotFound):
		return startOutsideEnvironment()
	case err != nil:
		return startCheckFailed(fmt.Errorf("get job %s: %w", id, err))
	case job == nil || job.EnvironmentID != w.environmentID:
		return startOutsideEnvironment()
	}
	w.jobs[id] = true
	return nil
}

func (w *startWalk) pipeline(ctx context.Context, id string) error {
	if w.seen[id] {
		return nil
	}
	w.seen[id] = true

	wf, err := w.store.GetPipeline(ctx, id)
	switch {
	case errors.Is(err, store.ErrPipelineNotFound):
		return startOutsideEnvironment()
	case err != nil:
		return startCheckFailed(fmt.Errorf("get pipeline %s: %w", id, err))
	case wf == nil || outside(wf.EnvironmentID, w.environmentID):
		return startOutsideEnvironment()
	}

	project, err := store.NewProjectScope(wf.ProjectID)
	if err != nil {
		return startCheckFailed(fmt.Errorf("get canary of pipeline %s: %w", id, err))
	}
	versions, err := w.routedVersions(ctx, project, id, wf.Version)
	if err != nil {
		return startCheckFailed(fmt.Errorf("get canary of pipeline %s: %w", id, err))
	}

	return w.versions(ctx, project, id, versions...)
}

// routedVersions is the versions a start of the pipeline may run: its current
// one and those a canary routes to.
func (w *startWalk) routedVersions(ctx context.Context, project store.ProjectScope, id string, current int) ([]int, error) {
	canary, err := w.store.GetLatestPipelineCanary(ctx, project, id)
	switch {
	case errors.Is(err, domain.ErrCanaryNotFound):
	case err != nil:
		return nil, err
	}
	return routedStartVersions(current, canary), nil
}

func routedStartVersions(current int, canary *domain.CanaryDeployment) []int {
	versions := []int{current}
	if canary != nil && canary.Routes(current) {
		for _, version := range []int{canary.SourceVersion, canary.TargetVersion} {
			if version > 0 && version != current {
				versions = append(versions, version)
			}
		}
	}
	return versions
}

// versions walks the steps of these versions of one pipeline of the project.
func (w *startWalk) versions(ctx context.Context, project store.ProjectScope, id string, versions ...int) error {
	for _, version := range versions {
		steps, err := w.store.ListStepsByPipelineVersionScoped(ctx, project, id, version)
		if err != nil {
			return startCheckFailed(fmt.Errorf("list steps of pipeline %s version %d: %w", id, version, err))
		}
		for i := range steps {
			if err := w.step(ctx, &steps[i]); err != nil {
				return err
			}
		}
	}
	return nil
}

func (w *startWalk) step(ctx context.Context, step *domain.PipelineStep) error {
	for _, jobID := range []string{step.JobID, step.CompensationJobID} {
		if jobID == "" {
			continue
		}
		if err := w.job(ctx, jobID); err != nil {
			return err
		}
	}
	if step.SubPipelineID == "" {
		return nil
	}
	return w.pipeline(ctx, step.SubPipelineID)
}

func startOutsideEnvironment() error {
	return deny(ErrForbidden, "the key's environment does not cover this target")
}

func startCheckFailed(cause error) error {
	return denyCause(ErrUnavailable, "the target's environment could not be checked", cause)
}
