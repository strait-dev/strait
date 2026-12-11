package api

import (
	"context"

	"github.com/danielgtaylor/huma/v2"

	"strait/internal/domain"
	"strait/internal/store"
)

// A handler acts on an object named by id only after loading it here. A row the
// caller does not own is answered as a missing one, so the two cannot be told
// apart. The scoped statement and row level security leave other projects' rows
// out first; the check on the row read is the layer that depends on neither.
//
// The owned form of a loader answers with the handler's error. The find form
// answers with the store's not found error, for a caller that skips what it does
// not own or answers it in its own words.

// findJob returns the job of the caller's project and environment.
func (s *Server) findJob(ctx context.Context, id string) (*domain.Job, error) {
	return findJobWith(ctx, id, s.tenantJob)
}

// findJobWith is findJob over another read, such as a cached one.
func findJobWith(ctx context.Context, id string, read func(context.Context, string) (*domain.Job, error)) (*domain.Job, error) {
	job, err := read(ctx, id)
	if err != nil {
		return nil, err
	}
	if job == nil || requireProjectMatch(ctx, job.ProjectID) != nil || requireEnvironmentMatch(ctx, job.EnvironmentID) != nil {
		return nil, store.ErrJobNotFound
	}
	return job, nil
}

func (s *Server) ownedJob(ctx context.Context, id string) (*domain.Job, error) {
	job, err := s.findJob(ctx, id)
	if err != nil {
		return nil, lookupError(err, store.ErrJobNotFound, "job not found", "failed to get job")
	}
	return job, nil
}

// ownedWorkflow returns the workflow of the caller's project. Workflows belong
// to the whole project: a handler that acts on one for an environment-bound key
// also asks what the workflow reaches.
func (s *Server) ownedWorkflow(ctx context.Context, id string) (*domain.Workflow, error) {
	wf, err := s.tenantWorkflow(ctx, id)
	if err != nil {
		return nil, lookupError(err, store.ErrWorkflowNotFound, "workflow not found", "failed to get workflow")
	}
	if wf == nil || requireProjectMatch(ctx, wf.ProjectID) != nil {
		return nil, huma.Error404NotFound("workflow not found")
	}
	return wf, nil
}

// findWorkflowRun returns the workflow run of the caller's project.
func (s *Server) findWorkflowRun(ctx context.Context, id string) (*domain.WorkflowRun, error) {
	return findWorkflowRunWith(ctx, id, s.tenantWorkflowRun)
}

// findWorkflowRunWith is findWorkflowRun over another read. The status read
// model reads by id for every caller, so for it the check here is the only one
// above row level security.
func findWorkflowRunWith(ctx context.Context, id string, read func(context.Context, string) (*domain.WorkflowRun, error)) (*domain.WorkflowRun, error) {
	run, err := read(ctx, id)
	if err != nil {
		return nil, err
	}
	if run == nil || requireProjectMatch(ctx, run.ProjectID) != nil {
		return nil, store.ErrWorkflowRunNotFound
	}
	return run, nil
}

func (s *Server) ownedWorkflowRun(ctx context.Context, id string) (*domain.WorkflowRun, error) {
	run, err := s.findWorkflowRun(ctx, id)
	if err != nil {
		return nil, lookupError(err, store.ErrWorkflowRunNotFound, "workflow run not found", "failed to get workflow run")
	}
	return run, nil
}

// ownedWorkflowRunToAct is ownedWorkflowRun for a handler that changes the run:
// an environment-bound key is also refused a run that reaches outside its
// environment.
func (s *Server) ownedWorkflowRunToAct(ctx context.Context, id string) (*domain.WorkflowRun, error) {
	run, err := s.ownedWorkflowRun(ctx, id)
	if err != nil {
		return nil, err
	}
	if err := s.requireRunEnvironment(ctx, run); err != nil {
		return nil, err
	}
	return run, nil
}

// ownedRun returns the run of the caller's project. An internal caller that
// named no project reads by id.
//
// An environment-bound key is held to the run's own environment, which it keeps
// when its job moves. The debug bundle embeds raw events, payloads and outputs,
// so this gate keeps a staging key from reading production telemetry.
func (s *Server) ownedRun(ctx context.Context, runID string) (*domain.JobRun, error) {
	var (
		run *domain.JobRun
		err error
	)
	if environmentIDFromContext(ctx) != "" {
		run, err = s.tenantRun(ctx, runID)
	} else {
		run, err = s.getRunWithStatusReadModel(ctx, runID)
	}
	if err != nil {
		return nil, lookupError(err, store.ErrRunNotFound, "run not found", "failed to get run")
	}
	// An internal caller that named no project reads by id.
	if projectIDFromContext(ctx) != "" && requireProjectMatch(ctx, run.ProjectID) != nil {
		return nil, huma.Error404NotFound("run not found")
	}
	return run, nil
}

// ownedJobGroup returns the job group of the caller's project, read in scope.
func (s *Server) ownedJobGroup(ctx context.Context, scope store.ProjectScope, id string) (*domain.JobGroup, error) {
	group, err := s.store.GetJobGroup(ctx, scope, id)
	if err != nil {
		return nil, lookupError(err, store.ErrJobGroupNotFound, "job group not found", "failed to get job group")
	}
	if group == nil || requireProjectMatch(ctx, group.ProjectID) != nil {
		return nil, huma.Error404NotFound("job group not found")
	}
	return group, nil
}

// ownedEnvironment returns the environment of the caller's project, which for an
// environment-bound key is its own.
func (s *Server) ownedEnvironment(ctx context.Context, scope store.TenantScope, id string) (*domain.Environment, error) {
	env, err := s.store.GetEnvironment(ctx, scope, id)
	if err != nil {
		return nil, lookupError(err, store.ErrEnvironmentNotFound, "environment not found", "failed to get environment")
	}
	if env == nil || requireProjectMatch(ctx, env.ProjectID) != nil || requireEnvironmentMatch(ctx, env.ID) != nil {
		return nil, huma.Error404NotFound("environment not found")
	}
	return env, nil
}
