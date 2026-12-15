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

// StartTargetStore reads what a job or workflow would run.
type StartTargetStore interface {
	GetJob(ctx context.Context, id string) (*domain.Job, error)
	GetWorkflow(ctx context.Context, id string) (*domain.Workflow, error)
	ListStepsByWorkflowVersionScoped(ctx context.Context, scope store.ProjectScope, workflowID string, version int) ([]domain.WorkflowStep, error)
	GetJobBySlug(ctx context.Context, scope store.TenantScope, slug string) (*domain.Job, error)
	GetWorkflowBySlug(ctx context.Context, projectID, slug string) (*domain.Workflow, error)
	GetLatestWorkflowCanary(ctx context.Context, scope store.ProjectScope, workflowID string) (*domain.CanaryDeployment, error)
}

// StartTargetBatchStore is the optional batch reader a StartTargetStore may
// implement. CheckWorkflowRuns uses it to read the workflows, steps, jobs and
// canaries of many runs in a few statements, then evaluates the same rules in
// memory.
type StartTargetBatchStore interface {
	GetWorkflowsByIDsScoped(ctx context.Context, scope store.ProjectScope, ids []string) (map[string]*domain.Workflow, error)
	GetJobsByIDsScoped(ctx context.Context, scope store.ProjectScope, ids []string) (map[string]*domain.Job, error)
	ListStepsByWorkflowVersionsScoped(ctx context.Context, scope store.ProjectScope, refs []store.WorkflowVersionRef) (map[store.WorkflowVersionRef][]domain.WorkflowStep, error)
	GetLatestWorkflowCanariesScoped(ctx context.Context, scope store.ProjectScope, workflowIDs []string) (map[string]*domain.CanaryDeployment, error)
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
// A job is in its own environment. A workflow pinned to another environment is
// refused. Any other one is in the actor's environment only when it runs at least
// one job and every job it can run is there: step and compensation jobs of every
// version a start can pick, and the same for its sub-workflows. A missing target
// is refused. A lookup that fails is ErrUnavailable.
func (t StartTargets) CheckEnvironment(ctx context.Context, actor Actor, targetType, targetID string) error {
	if actor.EnvironmentID == "" {
		return nil
	}
	walk := t.walk(actor)
	switch targetType {
	case "job":
		return walk.job(ctx, targetID)
	case "workflow":
		if err := walk.workflow(ctx, targetID); err != nil {
			return err
		}
		return walk.requireJob()
	default:
		return startOutsideEnvironment()
	}
}

// CheckRunEnvironment is CheckEnvironment for one version of a workflow: acting
// on a run, which keeps the version it started with, and routing traffic to a
// version. Sub-workflows are read as they are now.
func (t StartTargets) CheckRunEnvironment(ctx context.Context, actor Actor, workflowID string, version int) error {
	if actor.EnvironmentID == "" {
		return nil
	}
	walk := t.walk(actor)
	wf, err := walk.store.GetWorkflow(ctx, workflowID)
	switch {
	case errors.Is(err, store.ErrWorkflowNotFound):
		return startOutsideEnvironment()
	case err != nil:
		return startCheckFailed(fmt.Errorf("get workflow %s: %w", workflowID, err))
	case wf == nil || outside(wf.EnvironmentID, actor.EnvironmentID):
		return startOutsideEnvironment()
	}
	project, err := store.NewProjectScope(wf.ProjectID)
	if err != nil {
		return startCheckFailed(fmt.Errorf("scope workflow %s: %w", workflowID, err))
	}
	if err := walk.versions(ctx, project, workflowID, version); err != nil {
		return err
	}
	return walk.requireJob()
}

// CheckWorkflowRead refuses an environment-bound actor a read of a workflow
// outside its environment. A workflow pinned to the actor's environment is
// readable whatever it runs; any other one must pass CheckEnvironment.
func (t StartTargets) CheckWorkflowRead(ctx context.Context, actor Actor, workflowID string) error {
	if actor.EnvironmentID == "" {
		return nil
	}
	wf, err := t.Store.GetWorkflow(ctx, workflowID)
	switch {
	case errors.Is(err, store.ErrWorkflowNotFound):
		return startOutsideEnvironment()
	case err != nil:
		return startCheckFailed(fmt.Errorf("get workflow %s: %w", workflowID, err))
	case wf != nil && wf.EnvironmentID == actor.EnvironmentID:
		return nil
	}
	return t.CheckEnvironment(ctx, actor, "workflow", workflowID)
}

// CheckWorkflowRun is CheckRunEnvironment for an action on a run, which a run
// pinned to another environment refuses.
func (t StartTargets) CheckWorkflowRun(ctx context.Context, actor Actor, run *domain.WorkflowRun) error {
	if actor.EnvironmentID == "" {
		return nil
	}
	if outside(run.EnvironmentID, actor.EnvironmentID) {
		return startOutsideEnvironment()
	}
	return t.CheckRunEnvironment(ctx, actor, run.WorkflowID, run.WorkflowVersion)
}

// CheckWorkflowRunRead is CheckWorkflowRun for a read: a run pinned to the
// actor's environment is readable whatever its workflow runs now.
func (t StartTargets) CheckWorkflowRunRead(ctx context.Context, actor Actor, run *domain.WorkflowRun) error {
	if actor.EnvironmentID != "" && run.EnvironmentID == actor.EnvironmentID {
		return nil
	}
	return t.CheckWorkflowRun(ctx, actor, run)
}

// CheckWorkflowRuns is CheckWorkflowRun for several runs, one result per run in
// input order. When the store supports batch reads, the workflows, version step
// sets, jobs and canaries the checks need are loaded once and the same walks
// are evaluated in memory, so each rule and refusal is the one CheckWorkflowRun
// gives. A batch read that fails falls back to the single-run checks, which
// report the same per-run refusal or error.
func (t StartTargets) CheckWorkflowRuns(ctx context.Context, scope store.ProjectScope, actor Actor, runs []*domain.WorkflowRun) []error {
	results := make([]error, len(runs))
	if len(runs) == 0 || actor.EnvironmentID == "" {
		return results
	}
	targets := t
	if prefetched, ok := t.prefetchWorkflowRuns(ctx, scope, actor, runs); ok {
		targets.Store = prefetched
	}
	// The single checks share the prefetched store, so a failure inside one
	// check falls back only the reads it needs.
	return checkWorkflowRunsWith(ctx, actor, targets, runs)
}

func checkWorkflowRunsWith(ctx context.Context, actor Actor, targets StartTargets, runs []*domain.WorkflowRun) []error {
	cache := make(map[workflowRunCheckKey]error, len(runs))
	results := make([]error, len(runs))
	for i, run := range runs {
		if run == nil {
			results[i] = startOutsideEnvironment()
			continue
		}
		key := workflowRunCheckKey{workflowID: run.WorkflowID, version: run.WorkflowVersion, runEnvironment: run.EnvironmentID}
		checkErr, seen := cache[key]
		if !seen {
			checkErr = targets.CheckWorkflowRun(ctx, actor, run)
			cache[key] = checkErr
		}
		results[i] = checkErr
	}
	return results
}

type workflowRunCheckKey struct {
	workflowID     string
	version        int
	runEnvironment string
}

// prefetchWorkflowRuns loads the closure of the runs' checks with batch reads.
// It reports false when the store has no batch reader or a read fails, so the
// caller falls back to the single-run checks.
//
//nolint:cyclop,gocognit,gocyclo,maintidx,funcorder // The closure walk keeps each batch read in one place.
func (t StartTargets) prefetchWorkflowRuns(ctx context.Context, scope store.ProjectScope, actor Actor, runs []*domain.WorkflowRun) (*startTargetPrefetch, bool) {
	batch, ok := t.Store.(StartTargetBatchStore)
	if !ok || scope.ProjectID() == "" {
		return nil, false
	}
	pendingWorkflows := make(map[string]struct{})
	pendingSteps := make(map[store.WorkflowVersionRef]struct{})
	for _, run := range runs {
		if run == nil || outside(run.EnvironmentID, actor.EnvironmentID) {
			continue
		}
		pendingWorkflows[run.WorkflowID] = struct{}{}
		pendingSteps[store.WorkflowVersionRef{WorkflowID: run.WorkflowID, Version: run.WorkflowVersion}] = struct{}{}
	}
	prefetched := &startTargetPrefetch{
		workflows: make(map[string]*domain.Workflow),
		steps:     make(map[store.WorkflowVersionRef][]domain.WorkflowStep),
		canaries:  make(map[string]*domain.CanaryDeployment),
		jobs:      make(map[string]*domain.Job),
	}
	loadedWorkflows := make(map[string]bool)
	loadedSteps := make(map[store.WorkflowVersionRef]bool)
	loadedJobs := make(map[string]bool)
	pendingCanaries := make(map[string]struct{})
	pendingJobs := make(map[string]struct{})
	pendingSub := make(map[string]struct{})
	subHandled := make(map[string]bool)

	for {
		progressed := false
		if len(pendingWorkflows) > 0 {
			ids := slices.Sorted(maps.Keys(pendingWorkflows))
			loaded, err := batch.GetWorkflowsByIDsScoped(ctx, scope, ids)
			if err != nil {
				return nil, false
			}
			for _, id := range ids {
				loadedWorkflows[id] = true
				if wf := loaded[id]; wf != nil {
					prefetched.workflows[id] = wf
				}
			}
			pendingWorkflows = make(map[string]struct{})
			progressed = true
		}
		if len(pendingSteps) > 0 { //nolint:nestif // the closure walk collects sub-workflow inputs in one place
			refs := slices.SortedFunc(maps.Keys(pendingSteps), func(a, b store.WorkflowVersionRef) int {
				if a.WorkflowID != b.WorkflowID {
					if a.WorkflowID < b.WorkflowID {
						return -1
					}
					return 1
				}
				return a.Version - b.Version
			})
			loaded, err := batch.ListStepsByWorkflowVersionsScoped(ctx, scope, refs)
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
					if sub := step.SubWorkflowID; sub != "" {
						if !loadedWorkflows[sub] {
							pendingWorkflows[sub] = struct{}{}
						}
						pendingSub[sub] = struct{}{}
					}
				}
			}
			pendingSteps = make(map[store.WorkflowVersionRef]struct{})
			progressed = true
		}
		for sub := range pendingSub {
			if !loadedWorkflows[sub] {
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
			loaded, err := batch.GetLatestWorkflowCanariesScoped(ctx, scope, ids)
			if err != nil {
				return nil, false
			}
			for _, id := range ids {
				if canary := loaded[id]; canary != nil {
					prefetched.canaries[id] = canary
				}
				wf := prefetched.workflows[id]
				if wf == nil {
					continue
				}
				for _, version := range routedStartVersions(wf.Version, prefetched.canaries[id]) {
					ref := store.WorkflowVersionRef{WorkflowID: id, Version: version}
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
	workflows map[string]*domain.Workflow
	steps     map[store.WorkflowVersionRef][]domain.WorkflowStep
	canaries  map[string]*domain.CanaryDeployment
	jobs      map[string]*domain.Job
}

func (p *startTargetPrefetch) GetJob(_ context.Context, id string) (*domain.Job, error) {
	if job, ok := p.jobs[id]; ok && job != nil {
		return job, nil
	}
	return nil, store.ErrJobNotFound
}

func (p *startTargetPrefetch) GetWorkflow(_ context.Context, id string) (*domain.Workflow, error) {
	if wf, ok := p.workflows[id]; ok && wf != nil {
		return wf, nil
	}
	return nil, store.ErrWorkflowNotFound
}

func (p *startTargetPrefetch) ListStepsByWorkflowVersionScoped(_ context.Context, _ store.ProjectScope, workflowID string, version int) ([]domain.WorkflowStep, error) {
	return p.steps[store.WorkflowVersionRef{WorkflowID: workflowID, Version: version}], nil
}

func (p *startTargetPrefetch) GetJobBySlug(_ context.Context, _ store.TenantScope, _ string) (*domain.Job, error) {
	return nil, store.ErrJobNotFound
}

func (p *startTargetPrefetch) GetWorkflowBySlug(_ context.Context, _, _ string) (*domain.Workflow, error) {
	return nil, store.ErrWorkflowNotFound
}

func (p *startTargetPrefetch) GetLatestWorkflowCanary(_ context.Context, _ store.ProjectScope, workflowID string) (*domain.CanaryDeployment, error) {
	if canary, ok := p.canaries[workflowID]; ok && canary != nil {
		return canary, nil
	}
	return nil, domain.ErrCanaryNotFound
}

// outside reports a row pinned to an environment other than environmentID.
func outside(rowEnvironmentID, environmentID string) bool {
	return rowEnvironmentID != "" && rowEnvironmentID != environmentID
}

// CheckStepsEnvironment is CheckEnvironment for steps about to be saved as a
// workflow's definition.
func (t StartTargets) CheckStepsEnvironment(ctx context.Context, actor Actor, steps []domain.WorkflowStep) error {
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

// CheckChainEnvironment refuses a job about to be saved whose chain starts
// anything outside the actor's environment. A chain names its target by slug
// and resolves it in the job's project when the run ends, so a slug that names
// nothing yet is refused too. A job may chain to itself.
func (t StartTargets) CheckChainEnvironment(ctx context.Context, actor Actor, job *domain.Job) error {
	if actor.EnvironmentID == "" {
		return nil
	}
	for _, slug := range []string{job.OnCompleteTriggerJob, job.OnFailureTriggerJob} {
		if slug == "" || (slug == job.Slug && job.EnvironmentID == actor.EnvironmentID) {
			continue
		}
		if err := t.checkChainedJob(ctx, actor, job.ProjectID, slug); err != nil {
			return err
		}
	}
	for _, slug := range []string{job.OnCompleteTriggerWorkflow, job.OnFailureTriggerWorkflow} {
		if slug == "" {
			continue
		}
		if err := t.checkChainedWorkflow(ctx, actor, job.ProjectID, slug); err != nil {
			return err
		}
	}
	return nil
}

func (t StartTargets) checkChainedJob(ctx context.Context, actor Actor, projectID, slug string) error {
	project, err := store.NewProjectScope(projectID)
	if err != nil {
		return startCheckFailed(fmt.Errorf("get job %q: %w", slug, err))
	}
	// The whole project, so a target in another environment is refused below
	// and never mistaken for a slug that names nothing.
	target, err := t.Store.GetJobBySlug(ctx, project, slug)
	switch {
	case errors.Is(err, store.ErrJobNotFound):
		return startOutsideEnvironment()
	case err != nil:
		return startCheckFailed(fmt.Errorf("get job %q: %w", slug, err))
	case target == nil || target.EnvironmentID != actor.EnvironmentID:
		return startOutsideEnvironment()
	}
	return nil
}

func (t StartTargets) checkChainedWorkflow(ctx context.Context, actor Actor, projectID, slug string) error {
	target, err := t.Store.GetWorkflowBySlug(ctx, projectID, slug)
	switch {
	case errors.Is(err, store.ErrWorkflowNotFound):
		return startOutsideEnvironment()
	case err != nil:
		return startCheckFailed(fmt.Errorf("get workflow %q: %w", slug, err))
	case target == nil:
		return startOutsideEnvironment()
	}
	return t.CheckEnvironment(ctx, actor, "workflow", target.ID)
}

func (t StartTargets) walk(actor Actor) *startWalk {
	return &startWalk{store: t.Store, environmentID: actor.EnvironmentID, seen: map[string]bool{}, jobs: map[string]bool{}}
}

type startWalk struct {
	store         StartTargetStore
	environmentID string
	// seen holds the workflows already walked, so a cycle ends.
	seen map[string]bool
	// jobs holds the jobs already found in the environment, so each is read once.
	jobs map[string]bool
}

// requireJob refuses a workflow that runs no job: nothing places it in an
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

func (w *startWalk) workflow(ctx context.Context, id string) error {
	if w.seen[id] {
		return nil
	}
	w.seen[id] = true

	wf, err := w.store.GetWorkflow(ctx, id)
	switch {
	case errors.Is(err, store.ErrWorkflowNotFound):
		return startOutsideEnvironment()
	case err != nil:
		return startCheckFailed(fmt.Errorf("get workflow %s: %w", id, err))
	case wf == nil || outside(wf.EnvironmentID, w.environmentID):
		return startOutsideEnvironment()
	}

	project, err := store.NewProjectScope(wf.ProjectID)
	if err != nil {
		return startCheckFailed(fmt.Errorf("get canary of workflow %s: %w", id, err))
	}
	versions, err := w.routedVersions(ctx, project, id, wf.Version)
	if err != nil {
		return startCheckFailed(fmt.Errorf("get canary of workflow %s: %w", id, err))
	}

	return w.versions(ctx, project, id, versions...)
}

// routedVersions is the versions a start of the workflow may run: its current
// one and those a canary routes to.
func (w *startWalk) routedVersions(ctx context.Context, project store.ProjectScope, id string, current int) ([]int, error) {
	canary, err := w.store.GetLatestWorkflowCanary(ctx, project, id)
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

// versions walks the steps of these versions of one workflow of the project.
func (w *startWalk) versions(ctx context.Context, project store.ProjectScope, id string, versions ...int) error {
	for _, version := range versions {
		steps, err := w.store.ListStepsByWorkflowVersionScoped(ctx, project, id, version)
		if err != nil {
			return startCheckFailed(fmt.Errorf("list steps of workflow %s version %d: %w", id, version, err))
		}
		for i := range steps {
			if err := w.step(ctx, &steps[i]); err != nil {
				return err
			}
		}
	}
	return nil
}

func (w *startWalk) step(ctx context.Context, step *domain.WorkflowStep) error {
	for _, jobID := range []string{step.JobID, step.CompensationJobID} {
		if jobID == "" {
			continue
		}
		if err := w.job(ctx, jobID); err != nil {
			return err
		}
	}
	if step.SubWorkflowID == "" {
		return nil
	}
	return w.workflow(ctx, step.SubWorkflowID)
}

func startOutsideEnvironment() error {
	return deny(ErrForbidden, "the key's environment does not cover this target")
}

func startCheckFailed(cause error) error {
	return denyCause(ErrUnavailable, "the target's environment could not be checked", cause)
}
