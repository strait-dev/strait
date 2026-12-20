package rest

import (
	"context"
	"errors"
	"net/http"
	"slices"
	"strconv"

	"github.com/danielgtaylor/huma/v2"

	"strait/internal/access"
	"strait/internal/domain"
	"strait/internal/store"
)

// newActorGrant converts an actor into the compact grant carried by one
// context node. The environment id is set by bindEnvironment when present.
func newActorGrant(actor access.Actor) actorGrant {
	grant := actorGrant{
		actorID:   actor.ID,
		actorType: string(actor.Kind),
		projectID: actor.ProjectID,
		orgID:     actor.OrgID,
		sessionID: actor.SessionID,
	}
	switch {
	case actor.Kind != access.KindUser:
		if actor.Scopes != nil {
			grant.scopes = actor.Scopes
			grant.hasScopes = true
		}
	case actor.Ceiling != nil:
		grant.scopes = actor.Ceiling
		grant.hasScopes = true
		grant.oidcScopeClaimPresent = true
	default:
		// Empty and not nil: a nil list reads as the management secret.
		grant.scopes = []string{}
		grant.hasScopes = true
	}
	return grant
}

// withActor puts an authenticated caller on the context. It is the one writer of
// a caller's identity and grant, and accessActor reads back what it wrote. The
// management secret does not use it: its requests are marked as internal and
// carry no grant.
func withActor(ctx context.Context, actor access.Actor) context.Context {
	node := &actorRequestContext{Context: ctx, grant: newActorGrant(actor)}
	return bindEnvironment(node, actor.EnvironmentID)
}

// newAPIKeyActorNode builds the node an API key request carries; settle fills
// its prefetched reads and bindEnvironment adds the environment before it is
// exposed to handlers.
func newAPIKeyActorNode(ctx context.Context, actor access.Actor, apiKey *domain.APIKey) *apiKeyActorRequestContext {
	return &apiKeyActorRequestContext{
		Context:  ctx,
		grant:    newActorGrant(actor),
		apiKeyID: apiKey.ID,
		apiKey:   apiKey,
	}
}

// withAPIKeyActor carries the actor and the authenticated API key in one node,
// so an API key request builds one context node instead of two.
func withAPIKeyActor(ctx context.Context, actor access.Actor, apiKey *domain.APIKey) context.Context {
	return bindEnvironment(newAPIKeyActorNode(ctx, actor, apiKey), actor.EnvironmentID)
}

// accessActor is the caller of the request as the access module sees it.
func accessActor(ctx context.Context) access.Actor {
	scopes := scopesFromContext(ctx)
	actor := access.Actor{
		ID:             actorFromContext(ctx),
		InternalSecret: isInternalCaller(ctx),
		ProjectID:      projectIDFromContext(ctx),
		OrgID:          orgIDFromContext(ctx),
		EnvironmentID:  environmentIDFromContext(ctx),
		SessionID:      sessionIDFromContext(ctx),
	}
	if scopes == nil && isInternalCaller(ctx) {
		actor.Kind = access.KindInternal
		return actor
	}
	actor.Kind = access.Kind(actorTypeFromContext(ctx))
	if actor.Kind != access.KindUser {
		actor.Scopes = scopes
		return actor
	}
	switch {
	case len(scopes) > 0:
		actor.Ceiling = scopes
	case oidcScopeClaimPresent(ctx):
		actor.Ceiling = []string{}
	}
	return actor
}

// oidcScopeClaimPresent reports whether the caller's token named its scopes,
// which then cap what its role grants.
func oidcScopeClaimPresent(ctx context.Context) bool {
	present, _ := ctx.Value(ctxOIDCScopeClaimPresentKey).(bool)
	return present
}

// requestPermissions reads a person's grants for one check.
type requestPermissions struct {
	s *Server
	// fresh reads the role past the permission cache.
	fresh bool
}

var _ access.Permissions = requestPermissions{}

func (p requestPermissions) RolePermissions(ctx context.Context, projectID, userID string) ([]string, error) {
	if p.fresh {
		scope, err := store.NewProjectScope(projectID)
		if err != nil {
			return nil, err
		}
		return p.s.roleStore().GetUserPermissionsScoped(ctx, scope, userID)
	}
	if perms, cached := p.s.permCache.GetContext(ctx, projectID, userID); cached {
		return perms, nil
	}
	perms, version, err := p.s.loadUserPermissionsForCache(ctx, projectID, userID)
	if err != nil {
		return nil, err
	}
	if perms != nil {
		p.s.permCache.SetWithVersionContext(ctx, projectID, userID, perms, version)
	}
	return perms, nil
}

func (p requestPermissions) PolicyAllows(ctx context.Context, projectID, userID, permission string, resource access.Resource) bool {
	scope, err := store.NewProjectScope(projectID)
	if err != nil {
		return false
	}
	return slices.ContainsFunc(policyTypesOf(resource.Type), func(resourceType string) bool {
		actions, err := p.s.policyStore().GetResourcePoliciesScoped(ctx, scope, resourceType, resource.ID, userID)
		if err == nil && domain.HasScope(actions, permission) {
			return true
		}
		tags, ok := p.s.resourceTags(ctx, resourceType, resource.ID)
		if !ok {
			return false
		}
		tagActions, err := p.s.policyStore().GetTagPolicyActionsScoped(ctx, scope, resourceType, userID, tags)
		return err == nil && domain.HasScope(tagActions, permission)
	})
}

// policyTypesOf is the resource types that a policy on a resource may be stored under. The routes of runs take a run of
// every kind, and a policy on a run of a pipeline names its type pipeline_run.
func policyTypesOf(resourceType string) []string {
	if resourceType == resourceRun {
		return []string{resourceRun, resourcePipelineRun}
	}
	return []string{resourceType}
}

// authorizeContext checks one permission for the request's caller in the
// request's project.
func (s *Server) authorizeContext(ctx context.Context, perms access.Permissions, permission string, resource access.Resource) error {
	return access.Authorize(ctx, perms, accessActor(ctx), access.Request{
		Permission: permission,
		ProjectID:  projectIDFromContext(ctx),
		Resource:   resource,
	})
}

// accessStatus is the HTTP status of an access refusal.
func accessStatus(err error) int {
	switch {
	case errors.Is(err, access.ErrLockedOut):
		return http.StatusTooManyRequests
	case errors.Is(err, access.ErrUnauthenticated):
		return http.StatusUnauthorized
	case errors.Is(err, access.ErrUnavailable):
		return http.StatusInternalServerError
	default:
		return http.StatusForbidden
	}
}

// respondAccessError writes an authentication or authorization refusal.
func respondAccessError(w http.ResponseWriter, r *http.Request, err error) {
	writeTypedError(w, r, accessError(err))
}

// accessError is an access refusal as a typed handler returns it. A lockout
// says when to retry.
func accessError(err error) error {
	status := accessStatus(err)
	if status == http.StatusInternalServerError {
		return internalError(access.Reason(err, "access denied"), err)
	}
	var denial *access.DeniedError
	if errors.As(err, &denial) && denial.RetryAfter > 0 {
		return &typedAPIError{
			status:   status,
			apiError: APIError{Code: defaultErrorCode(status), Message: access.Reason(err, "access denied")},
			headers:  map[string]string{headerRetryAfter: strconv.Itoa(int(denial.RetryAfter.Seconds()))},
		}
	}
	return huma.NewError(status, access.Reason(err, "access denied"))
}

// projectPathScope is the scope of a project the request names, under the one
// rule for that.
func (s *Server) projectPathScope(ctx context.Context, action access.ProjectAction, projectID string) (store.ProjectScope, error) {
	if projectID == "" {
		return store.ProjectScope{}, huma.Error400BadRequest("project_id is required")
	}
	scope, err := access.ProjectPaths{Store: s.store}.Scope(ctx, accessActor(ctx), action, projectID)
	if err != nil {
		return store.ProjectScope{}, accessError(err)
	}
	return scope, nil
}

func (s *Server) startTargets() access.StartTargets {
	return access.StartTargets{Store: s.store}
}

// startEnvironmentError answers a key whose environment does not cover what it
// asked to start as if that did not exist, as every environment mismatch is
// answered.
func startEnvironmentError(err error, notFound string) error {
	if errors.Is(err, access.ErrForbidden) {
		return huma.Error404NotFound(notFound)
	}
	return accessError(err)
}

// requireRunEnvironment refuses an environment-scoped key that would act on a
// pipeline run reaching outside its environment.
func (s *Server) requireRunEnvironment(ctx context.Context, run *domain.PipelineRun) error {
	err := s.startTargets().CheckPipelineRun(ctx, accessActor(ctx), run)
	if err != nil {
		return pipelineRunActionError(ctx, run, err)
	}
	return nil
}

// pipelineRunActionError answers a refused action on a pipeline run as the same
// refusal of a job run is answered: 403 to a key that reads the run, which one
// pinned to its environment is, and not found to any other.
func pipelineRunActionError(ctx context.Context, run *domain.PipelineRun, err error) error {
	if errors.Is(err, access.ErrForbidden) && run.EnvironmentID == environmentIDFromContext(ctx) {
		return huma.Error403Forbidden("the pipeline runs jobs outside this environment; use a project-wide key")
	}
	return startEnvironmentError(err, "pipeline run not found")
}

// requirePipelineEnvironment refuses an environment-scoped key that would change
// a pipeline reaching outside its environment.
func (s *Server) requirePipelineEnvironment(ctx context.Context, pipelineID string) error {
	err := s.startTargets().CheckEnvironment(ctx, accessActor(ctx), fieldPipeline, pipelineID)
	if err != nil {
		return startEnvironmentError(err, "pipeline not found")
	}
	return nil
}

// requireStepsEnvironment refuses an environment-scoped key that would save a
// pipeline definition reaching outside its environment.
func (s *Server) requireStepsEnvironment(ctx context.Context, steps []domain.PipelineStep) error {
	err := s.startTargets().CheckStepsEnvironment(ctx, accessActor(ctx), steps)
	if err != nil {
		return startEnvironmentError(err, "pipeline step target not found")
	}
	return nil
}
