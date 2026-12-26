package rest

import (
	"context"
	"errors"
	"slices"

	"github.com/danielgtaylor/huma/v2"

	"strait/internal/access"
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
	run, err := s.tenantPipelineRun(ctx, id)
	if err != nil {
		return nil, err
	}
	if run == nil || requireProjectMatch(ctx, run.ProjectID) != nil {
		return nil, store.ErrPipelineRunNotFound
	}
	return run, nil
}

// ownedRun returns the run of any kind that the caller reads. A run of another project or environment and a hidden dead
// letter are answered as a missing run. A key of one environment also reads a pipeline run of the whole project whose
// jobs are all in that environment.
func (s *Server) ownedRun(ctx context.Context, runID string) (*domain.Run, error) {
	scope, err := requestTenantScope(ctx)
	if err != nil {
		return nil, err
	}
	run, err := s.anyRunStore().GetRunOfAnyKind(ctx, scope, runID, s.readsRun)
	if err != nil {
		return nil, lookupError(err, store.ErrRunNotFound, "run not found", "failed to get run")
	}
	if run == nil || requireProjectMatch(ctx, run.ProjectID) != nil {
		return nil, huma.Error404NotFound("run not found")
	}
	return run, nil
}

func (s *Server) readsRun(ctx context.Context, run *domain.Run) (bool, error) {
	err := s.startTargets().CheckRunRead(ctx, accessActor(ctx), run)
	if errors.Is(err, access.ErrForbidden) {
		return false, nil
	}
	return err == nil, err
}

// ownedRunOfKind is ownedRun for an operation that only some kinds of run have.
func (s *Server) ownedRunOfKind(ctx context.Context, runID string, kinds ...domain.RunKind) (*domain.Run, error) {
	run, err := s.ownedRun(ctx, runID)
	if err != nil {
		return nil, err
	}
	if !slices.Contains(kinds, run.Kind) {
		return nil, errNotSupportedForKind
	}
	return run, nil
}

// ownedRunOrHidden returns a run also when it is a hidden dead letter, for an unmask and a
// purge. Nothing else may call it: a hidden run is not read. An internal caller
// that named no project reads by id.
//
// An environment-bound key is held to the run's own environment, which it keeps
// when its job moves. The debug bundle embeds raw events, payloads and outputs,
// so this gate keeps a staging key from reading production telemetry.
func (s *Server) ownedRunOrHidden(ctx context.Context, runID string) (*domain.JobRun, error) {
	run, err := s.tenantRun(ctx, runID)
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
		return nil, lookupError(err, store.ErrRoleNotFound, messageRoleNotFound, "failed to get role")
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

// ownedEventTrigger returns the wait of the caller's project and environment.
func (s *Server) ownedEventTrigger(ctx context.Context, waitID string) (*domain.EventTrigger, error) {
	projectID := projectIDFromContext(ctx)
	if projectID == "" {
		return nil, huma.Error400BadRequest("project context is required -- authenticate with an API key")
	}
	scope, err := requestScopeIn(ctx, projectID)
	if err != nil {
		return nil, err
	}
	waits, err := areaStoreOf[waitStore](s.store)
	if err != nil {
		return nil, err
	}
	wait, err := waits.GetRunWait(ctx, scope, waitID)
	if err != nil && !errors.Is(err, store.ErrEventTriggerNotFound) {
		return nil, internalError("failed to get the wait", err)
	}
	if wait == nil || requireProjectMatch(ctx, wait.ProjectID) != nil || requireEnvironmentMatch(ctx, wait.EnvironmentID) != nil {
		return nil, huma.Error404NotFound("wait not found")
	}
	return wait, nil
}

// requireNamedProject refuses a request body that names another project than the
// caller's. It is a 403 and not a 404: no object was asked for.
func requireNamedProject(ctx context.Context, projectID string) error {
	if requireProjectMatch(ctx, projectID) != nil {
		return huma.Error403Forbidden("project_id does not match authenticated project")
	}
	return nil
}
