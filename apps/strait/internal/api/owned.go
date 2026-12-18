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
//
// A loader that only reads the store takes the one read it makes.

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

// ownedPipeline returns the pipeline of the caller's project. Pipelines belong
// to the whole project: a handler that acts on one for an environment-bound key
// also asks what the pipeline reaches.
func (s *Server) ownedPipeline(ctx context.Context, id string) (*domain.Pipeline, error) {
	wf, err := s.tenantPipeline(ctx, id)
	if err != nil {
		return nil, lookupError(err, store.ErrPipelineNotFound, "pipeline not found", "failed to get pipeline")
	}
	if wf == nil || requireProjectMatch(ctx, wf.ProjectID) != nil {
		return nil, huma.Error404NotFound("pipeline not found")
	}
	return wf, nil
}

// findPipelineRun returns the pipeline run of the caller's project.
func (s *Server) findPipelineRun(ctx context.Context, id string) (*domain.PipelineRun, error) {
	return findPipelineRunWith(ctx, id, s.tenantPipelineRun)
}

// findPipelineRunWith is findPipelineRun over another read. The status read
// model reads by id for every caller, so for it the check here is the only one
// above row level security.
func findPipelineRunWith(ctx context.Context, id string, read func(context.Context, string) (*domain.PipelineRun, error)) (*domain.PipelineRun, error) {
	run, err := read(ctx, id)
	if err != nil {
		return nil, err
	}
	if run == nil || requireProjectMatch(ctx, run.ProjectID) != nil {
		return nil, store.ErrPipelineRunNotFound
	}
	return run, nil
}

func (s *Server) ownedPipelineRun(ctx context.Context, id string) (*domain.PipelineRun, error) {
	run, err := s.findPipelineRun(ctx, id)
	if err != nil {
		return nil, lookupError(err, store.ErrPipelineRunNotFound, "pipeline run not found", "failed to get pipeline run")
	}
	return run, nil
}

// ownedPipelineRunToAct is ownedPipelineRun for a handler that changes the run:
// an environment-bound key is also refused a run that reaches outside its
// environment.
func (s *Server) ownedPipelineRunToAct(ctx context.Context, id string) (*domain.PipelineRun, error) {
	run, err := s.ownedPipelineRun(ctx, id)
	if err != nil {
		return nil, err
	}
	if err := s.requireRunEnvironment(ctx, run); err != nil {
		return nil, err
	}
	return run, nil
}

// ownedRun returns the run of the caller's project. A hidden dead letter is
// answered as a missing run.
func (s *Server) ownedRun(ctx context.Context, runID string) (*domain.JobRun, error) {
	run, err := s.ownedRunOrHidden(ctx, runID)
	if err != nil {
		return nil, err
	}
	if err := s.refuseHiddenRun(ctx, run); err != nil {
		return nil, err
	}
	return run, nil
}

// ownedRunOrHidden is ownedRun with the hidden dead letters, for an unmask and a
// purge. Nothing else may call it: a hidden run is not read. An internal caller
// that named no project reads by id.
//
// An environment-bound key is held to the run's own environment, which it keeps
// when its job moves. The debug bundle embeds raw events, payloads and outputs,
// so this gate keeps a staging key from reading production telemetry.
func (s *Server) ownedRunOrHidden(ctx context.Context, runID string) (*domain.JobRun, error) {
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

type jobGroupReader interface {
	GetJobGroup(ctx context.Context, scope store.ProjectScope, id string) (*domain.JobGroup, error)
}

// ownedJobGroup returns the job group of the caller's project, read in scope.
func ownedJobGroup(ctx context.Context, groups jobGroupReader, scope store.ProjectScope, id string) (*domain.JobGroup, error) {
	group, err := groups.GetJobGroup(ctx, scope, id)
	if err != nil {
		return nil, lookupError(err, store.ErrJobGroupNotFound, "job group not found", "failed to get job group")
	}
	if group == nil || requireProjectMatch(ctx, group.ProjectID) != nil {
		return nil, huma.Error404NotFound("job group not found")
	}
	return group, nil
}

type environmentReader interface {
	GetEnvironment(ctx context.Context, scope store.TenantScope, id string) (*domain.Environment, error)
}

// ownedEnvironment returns the environment of the caller's project, which for an
// environment-bound key is its own.
func ownedEnvironment(ctx context.Context, environments environmentReader, scope store.TenantScope, id string) (*domain.Environment, error) {
	env, err := environments.GetEnvironment(ctx, scope, id)
	if err != nil {
		return nil, lookupError(err, store.ErrEnvironmentNotFound, "environment not found", "failed to get environment")
	}
	if env == nil || requireProjectMatch(ctx, env.ProjectID) != nil || requireEnvironmentMatch(ctx, env.ID) != nil {
		return nil, huma.Error404NotFound("environment not found")
	}
	return env, nil
}

type roleReader interface {
	GetProjectRole(ctx context.Context, scope store.ProjectScope, id string) (*domain.ProjectRole, error)
}

// findRole returns the role of the caller's project, read in scope.
func findRole(ctx context.Context, roles roleReader, scope store.ProjectScope, id string) (*domain.ProjectRole, error) {
	role, err := roles.GetProjectRole(ctx, scope, id)
	if err != nil {
		return nil, err
	}
	if role == nil || requireProjectMatch(ctx, role.ProjectID) != nil {
		return nil, store.ErrRoleNotFound
	}
	return role, nil
}

func ownedRole(ctx context.Context, roles roleReader, scope store.ProjectScope, id string) (*domain.ProjectRole, error) {
	role, err := findRole(ctx, roles, scope, id)
	if err != nil {
		return nil, lookupError(err, store.ErrRoleNotFound, "role not found", "failed to get role")
	}
	return role, nil
}

type apiKeyReader interface {
	GetAPIKeyByID(ctx context.Context, scope store.ProjectScope, id string) (*domain.APIKey, error)
}

// ownedAPIKey returns the API key of the caller's project and environment, read
// in scope.
func ownedAPIKey(ctx context.Context, keys apiKeyReader, scope store.ProjectScope, id string) (*domain.APIKey, error) {
	key, err := keys.GetAPIKeyByID(ctx, scope, id)
	if err != nil {
		return nil, lookupError(err, store.ErrAPIKeyNotFound, "api key not found", "failed to get api key")
	}
	if key == nil || requireProjectMatch(ctx, key.ProjectID) != nil || requireEnvironmentMatch(ctx, key.EnvironmentID) != nil {
		return nil, huma.Error404NotFound("api key not found")
	}
	return key, nil
}

// ownedWebhookSubscription returns the webhook subscription of the caller's
// project. A handler asks for a project-wide key itself, before the read.
func ownedWebhookSubscription(ctx context.Context, subscriptions webhookSubscriptionReader, id string) (*domain.WebhookSubscription, error) {
	sub, err := tenantWebhookSubscription(ctx, subscriptions, id)
	if err != nil {
		return nil, lookupError(err, store.ErrWebhookSubscriptionNotFound, "webhook subscription not found", "failed to get webhook subscription")
	}
	if sub == nil || requireProjectMatch(ctx, sub.ProjectID) != nil {
		return nil, huma.Error404NotFound("webhook subscription not found")
	}
	return sub, nil
}

// ownedEventTrigger returns the trigger the caller may act on under eventKey. An
// internal caller that named no project reads by key, and the bypass is recorded
// for the trigger's project under auditAction and handlerName.
func (s *Server) ownedEventTrigger(ctx context.Context, eventKey, triggerID, auditAction, handlerName string) (*domain.EventTrigger, error) {
	projectID := projectIDFromContext(ctx)
	if projectID == "" && !isInternalCaller(ctx) {
		return nil, huma.Error400BadRequest("project context is required -- authenticate with an API key")
	}
	trigger, err := s.resolveEventTriggerByKey(ctx, eventKey, projectID, triggerID)
	if err != nil {
		return nil, internalError("failed to get event trigger", err)
	}
	if trigger == nil || requireProjectMatch(ctx, trigger.ProjectID) != nil {
		return nil, huma.Error404NotFound("event trigger not found")
	}
	if projectID == "" && isInternalCaller(ctx) {
		s.emitInternalSecretBypassAuditForProject(ctx, trigger.ProjectID, auditAction, handlerName, "event_trigger", trigger.ID)
	}
	if requireEnvironmentMatch(ctx, trigger.EnvironmentID) != nil {
		return nil, huma.Error404NotFound("event trigger not found")
	}
	return trigger, nil
}

// requireNamedProject refuses a request body that names another project than the
// caller's. It is a 403 and not a 404: no object was asked for.
func requireNamedProject(ctx context.Context, projectID string) error {
	if requireProjectMatch(ctx, projectID) != nil {
		return huma.Error403Forbidden("project_id does not match authenticated project")
	}
	return nil
}
