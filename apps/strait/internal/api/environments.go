package api

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/danielgtaylor/huma/v2"

	"strait/internal/domain"
	"strait/internal/projects"
	"strait/internal/store"
	"strait/internal/usage"
)

type CreateEnvironmentRequest struct {
	ProjectID string            `json:"project_id" validate:"required"`
	Name      string            `json:"name" validate:"required,max=255"`
	Slug      string            `json:"slug" validate:"required,max=255"`
	ParentID  string            `json:"parent_id,omitempty"`
	Variables map[string]string `json:"variables,omitempty"`
}

type UpdateEnvironmentRequest struct {
	Name      *string            `json:"name,omitempty"`
	Slug      *string            `json:"slug,omitempty"`
	ParentID  *string            `json:"parent_id,omitempty"`
	Variables *map[string]string `json:"variables,omitempty"`
	// KMSKeyARN is the key that wraps this environment's data keys. Only the
	// internal secret may set it: it names a key the server can use.
	KMSKeyARN *string `json:"kms_key_arn,omitempty"`
}

type EnvironmentResponse struct {
	ID                   string     `json:"id"`
	ProjectID            string     `json:"project_id"`
	Name                 string     `json:"name"`
	Slug                 string     `json:"slug"`
	ParentID             string     `json:"parent_id,omitempty"`
	IsStandard           bool       `json:"is_standard"`
	VariableKeys         []string   `json:"variable_keys,omitempty"`
	ResolvedVariableKeys []string   `json:"resolved_variable_keys,omitempty"`
	ArchivedAt           *time.Time `json:"archived_at,omitempty"`
	KMSKeyARN            string     `json:"kms_key_arn,omitempty"`
	CreatedAt            time.Time  `json:"created_at"`
	UpdatedAt            time.Time  `json:"updated_at"`
}

// CreateEnvironmentInput is the typed input for creating an environment.
type CreateEnvironmentInput struct {
	Body CreateEnvironmentRequest
}

// CreateEnvironmentOutput is the typed output for creating an environment.
type CreateEnvironmentOutput struct {
	Body EnvironmentResponse
}

func (s *Server) handleCreateEnvironment(ctx context.Context, input *CreateEnvironmentInput) (*CreateEnvironmentOutput, error) {
	req := input.Body

	if err := s.validate.Struct(&req); err != nil {
		return nil, newValidationError(err)
	}

	if err := requireProjectMatch(ctx, req.ProjectID); err != nil {
		return nil, huma.Error403Forbidden("project_id does not match authenticated project")
	}
	if environmentIDFromContext(ctx) != "" {
		return nil, huma.Error403Forbidden("environment-scoped credentials cannot create environments")
	}

	if err := s.validateEnvironmentParent(ctx, req.ProjectID, "", req.ParentID); err != nil {
		return nil, err
	}
	if len(req.Variables) > 0 {
		if err := s.requireEnvironmentVariableWrite(ctx); err != nil {
			return nil, err
		}
		if err := s.validateEnvironmentEndpointOverride(req.Variables); err != nil {
			return nil, err
		}
	}

	env := &domain.Environment{
		ProjectID: req.ProjectID,
		Name:      req.Name,
		Slug:      req.Slug,
		ParentID:  req.ParentID,
		Variables: req.Variables,
	}

	scope, err := requestProjectScope(req.ProjectID)
	if err != nil {
		return nil, err
	}
	if err := s.admitCreate(ctx, req.ProjectID, usage.LimitEnvironments); err != nil {
		return nil, err
	}
	if err := s.projectService().CreateEnvironment(ctx, scope, env); err != nil {
		return nil, environmentAPIError(err, "create")
	}

	s.emitAuditEvent(ctx, domain.AuditActionEnvironmentCreated, "environment", env.ID, map[string]any{
		"name":          env.Name,
		"slug":          env.Slug,
		"parent_id":     env.ParentID,
		"variable_keys": env.VariableKeys,
	})

	return &CreateEnvironmentOutput{Body: environmentResponse(env, nil)}, nil
}

// GetEnvironmentInput is the typed input for getting an environment.
type GetEnvironmentInput struct {
	EnvID string `path:"envID"`
}

// GetEnvironmentOutput is the typed output for getting an environment.
type GetEnvironmentOutput struct {
	Body EnvironmentResponse
}

func (s *Server) handleGetEnvironment(ctx context.Context, input *GetEnvironmentInput) (*GetEnvironmentOutput, error) {
	scope, err := requestTenantScope(ctx)
	if err != nil {
		return nil, err
	}
	env, err := s.store.GetEnvironment(ctx, scope, input.EnvID)
	if err != nil {
		if errors.Is(err, store.ErrEnvironmentNotFound) {
			return nil, huma.Error404NotFound("environment not found")
		}
		return nil, huma.Error500InternalServerError("failed to get environment")
	}

	if err := requireProjectMatch(ctx, env.ProjectID); err != nil {
		return nil, huma.Error404NotFound("environment not found")
	}
	if err := requireEnvironmentMatch(ctx, env.ID); err != nil {
		return nil, huma.Error404NotFound("environment not found")
	}

	names, err := s.projectService().VariableNames(ctx, scope, input.EnvID)
	if err != nil {
		return nil, environmentAPIError(err, "resolve variables of")
	}

	return &GetEnvironmentOutput{Body: environmentResponse(env, names)}, nil
}

// ListEnvironmentsInput is the typed input for listing environments.
type ListEnvironmentsInput struct {
	Limit  string `query:"limit"`
	Cursor string `query:"cursor"`
}

// ListEnvironmentsOutput is the typed output for listing environments.
type ListEnvironmentsOutput struct {
	Body PaginatedResponse
}

func (s *Server) handleListEnvironments(ctx context.Context, input *ListEnvironmentsInput) (*ListEnvironmentsOutput, error) {
	scope, err := requestTenantScope(ctx)
	if err != nil {
		return nil, err
	}

	limit, cursor, err := parsePaginationFromStrings(input.Limit, input.Cursor)
	if err != nil {
		return nil, huma.Error400BadRequest(err.Error())
	}

	envs, err := s.store.ListEnvironments(ctx, scope, limit+1, cursor)
	if err != nil {
		return nil, huma.Error500InternalServerError("failed to list environments")
	}
	if environmentID := environmentIDFromContext(ctx); environmentID != "" {
		filtered := envs[:0]
		for _, env := range envs {
			if env.ID == environmentID {
				filtered = append(filtered, env)
			}
		}
		envs = filtered
	}

	responses := make([]EnvironmentResponse, 0, len(envs))
	for i := range envs {
		responses = append(responses, environmentResponse(&envs[i], nil))
	}

	return &ListEnvironmentsOutput{Body: paginatedResult(responses, limit, func(e EnvironmentResponse) string {
		return e.CreatedAt.Format(time.RFC3339Nano)
	})}, nil
}

// UpdateEnvironmentInput is the typed input for updating an environment.
type UpdateEnvironmentInput struct {
	EnvID string `path:"envID"`
	Body  UpdateEnvironmentRequest
}

// UpdateEnvironmentOutput is the typed output for updating an environment.
type UpdateEnvironmentOutput struct {
	Body EnvironmentResponse
}

func (s *Server) handleUpdateEnvironment(ctx context.Context, input *UpdateEnvironmentInput) (*UpdateEnvironmentOutput, error) {
	scope, err := requestTenantScope(ctx)
	if err != nil {
		return nil, err
	}
	env, err := s.store.GetEnvironment(ctx, scope, input.EnvID)
	if err != nil {
		if errors.Is(err, store.ErrEnvironmentNotFound) {
			return nil, huma.Error404NotFound("environment not found")
		}
		return nil, huma.Error500InternalServerError("failed to get environment")
	}

	if err := requireProjectMatch(ctx, env.ProjectID); err != nil {
		return nil, huma.Error404NotFound("environment not found")
	}
	if err := requireEnvironmentMatch(ctx, env.ID); err != nil {
		return nil, huma.Error404NotFound("environment not found")
	}

	req := input.Body
	if req.Name != nil {
		env.Name = *req.Name
	}
	if req.Slug != nil {
		env.Slug = *req.Slug
	}
	if req.ParentID != nil {
		if err := s.validateEnvironmentParent(ctx, env.ProjectID, env.ID, *req.ParentID); err != nil {
			return nil, err
		}
		env.ParentID = *req.ParentID
	}
	if req.Variables != nil {
		if err := s.requireEnvironmentVariableWrite(ctx); err != nil {
			return nil, err
		}
		if err := s.validateEnvironmentEndpointOverride(*req.Variables); err != nil {
			return nil, err
		}
		env.Variables = *req.Variables
		if env.Variables == nil {
			env.Variables = map[string]string{}
		}
	}
	if req.KMSKeyARN != nil {
		if !isInternalCaller(ctx) {
			return nil, huma.Error403Forbidden("kms_key_arn requires the internal secret")
		}
		env.KMSKeyARN = *req.KMSKeyARN
	}

	if err := s.projectService().UpdateEnvironment(ctx, scope, env); err != nil {
		return nil, environmentAPIError(err, "update")
	}

	changedFields := []string{}
	if req.Name != nil {
		changedFields = append(changedFields, "name")
	}
	if req.Slug != nil {
		changedFields = append(changedFields, "slug")
	}
	if req.ParentID != nil {
		changedFields = append(changedFields, "parent_id")
	}
	if req.Variables != nil {
		changedFields = append(changedFields, "variables")
	}
	s.emitAuditEvent(ctx, domain.AuditActionEnvironmentUpdated, "environment", env.ID, map[string]any{
		"name":           env.Name,
		"changed_fields": changedFields,
		"variable_keys":  env.VariableKeys,
	})

	return &UpdateEnvironmentOutput{Body: environmentResponse(env, nil)}, nil
}

// validateEnvironmentEndpointOverride applies the job endpoint SSRF rules to the
// ENDPOINT_URL variable, which dispatch uses in place of a job's own endpoint.
// The executor re-validates the value at dispatch; refusing it at write time
// keeps a private or malformed URL from being stored at all.
func (s *Server) validateEnvironmentEndpointOverride(vars map[string]string) error {
	for name, value := range vars {
		if value == maskedVariableValue {
			return huma.Error400BadRequest("variable " + name + " holds the response mask, not a value")
		}
	}
	raw := vars[endpointOverrideVariable]
	if raw == "" {
		return nil
	}
	if err := s.validateEndpointURL(raw); err != nil {
		return huma.Error400BadRequest("invalid ENDPOINT_URL variable: " + err.Error())
	}
	return nil
}

func (s *Server) requireEnvironmentVariableWrite(ctx context.Context) error {
	if isInternalCaller(ctx) {
		return nil
	}

	projectID := projectIDFromContext(ctx)
	if projectID == "" {
		return huma.Error403Forbidden("environment variables require project context")
	}

	scopes := scopesFromContext(ctx)
	switch actorTypeFromContext(ctx) {
	case "api_key":
		if !domain.HasScopeStrict(scopes, domain.ScopeSecretsWrite) {
			return huma.Error403Forbidden("environment variables require secrets:write")
		}
		return nil
	case "user":
		actorID := actorFromContext(ctx)
		if actorID == "" {
			return huma.Error403Forbidden("environment variables require actor context")
		}
		if ctx.Value(ctxOIDCScopeClaimPresentKey) == true && len(scopes) == 0 {
			return huma.Error403Forbidden("environment variables require secrets:write")
		}
		if len(scopes) > 0 && !domain.HasScopeStrict(scopes, domain.ScopeSecretsWrite) {
			return huma.Error403Forbidden("environment variables require secrets:write")
		}
		perms, err := s.store.GetUserPermissions(ctx, projectID, actorID)
		if err != nil {
			return huma.Error500InternalServerError("failed to load permissions")
		}
		if !domain.HasScopeStrict(perms, domain.ScopeSecretsWrite) {
			return huma.Error403Forbidden("environment variables require secrets:write")
		}
		return nil
	default:
		return huma.Error403Forbidden("environment variables require authenticated actor")
	}
}

// DeleteEnvironmentInput is the typed input for deleting an environment.
type DeleteEnvironmentInput struct {
	EnvID string `path:"envID"`
}

func (s *Server) handleDeleteEnvironment(ctx context.Context, input *DeleteEnvironmentInput) (*struct{}, error) {
	scope, err := requestTenantScope(ctx)
	if err != nil {
		return nil, err
	}
	env, err := s.store.GetEnvironment(ctx, scope, input.EnvID)
	if err != nil {
		if errors.Is(err, store.ErrEnvironmentNotFound) {
			return nil, huma.Error404NotFound("environment not found")
		}
		return nil, huma.Error500InternalServerError("failed to get environment")
	}

	if err := requireProjectMatch(ctx, env.ProjectID); err != nil {
		return nil, huma.Error404NotFound("environment not found")
	}
	if err := requireEnvironmentMatch(ctx, env.ID); err != nil {
		return nil, huma.Error404NotFound("environment not found")
	}

	if err := s.projectService().DeleteEnvironment(ctx, scope, input.EnvID); err != nil {
		return nil, environmentAPIError(err, "delete")
	}

	s.emitAuditEvent(ctx, domain.AuditActionEnvironmentDeleted, "environment", input.EnvID, map[string]any{
		"name": env.Name,
		"slug": env.Slug,
	})

	return nil, nil
}

// GetResolvedVariablesInput is the typed input for getting resolved variables.
type GetResolvedVariablesInput struct {
	EnvID string `path:"envID"`
}

// GetResolvedVariablesOutput is the typed output for getting resolved variables.
type GetResolvedVariablesOutput struct {
	Body map[string]map[string]string
}

func (s *Server) handleGetResolvedVariables(ctx context.Context, input *GetResolvedVariablesInput) (*GetResolvedVariablesOutput, error) {
	scope, err := requestTenantScope(ctx)
	if err != nil {
		return nil, err
	}
	env, err := s.store.GetEnvironment(ctx, scope, input.EnvID)
	if err != nil {
		if errors.Is(err, store.ErrEnvironmentNotFound) {
			return nil, huma.Error404NotFound("environment not found")
		}
		return nil, huma.Error500InternalServerError("failed to get environment")
	}

	if err := requireProjectMatch(ctx, env.ProjectID); err != nil {
		return nil, huma.Error404NotFound("environment not found")
	}
	if err := requireEnvironmentMatch(ctx, env.ID); err != nil {
		return nil, huma.Error404NotFound("environment not found")
	}

	names, err := s.projectService().VariableNames(ctx, scope, input.EnvID)
	if err != nil {
		return nil, environmentAPIError(err, "resolve variables of")
	}
	masked := make(map[string]string, len(names))
	for _, name := range names {
		masked[name] = maskedVariableValue
	}

	return &GetResolvedVariablesOutput{Body: map[string]map[string]string{"variables": masked}}, nil
}

// maskedVariableValue stands in for every variable value in a response. A
// write of it is refused, so a client cannot store the mask over a value.
const maskedVariableValue = "[redacted]"

func (s *Server) validateEnvironmentParent(ctx context.Context, projectID, envID, parentID string) error {
	if parentID == "" {
		return nil
	}
	if envID != "" && parentID == envID {
		return huma.Error400BadRequest("environment cannot inherit from itself")
	}
	if callerEnvID := environmentIDFromContext(ctx); callerEnvID != "" && parentID != callerEnvID {
		return huma.Error404NotFound("parent environment not found")
	}
	scope, err := requestProjectScope(projectID)
	if err != nil {
		return err
	}
	parent, err := s.store.GetEnvironment(ctx, scope, parentID)
	if err != nil {
		if errors.Is(err, store.ErrEnvironmentNotFound) {
			return huma.Error404NotFound("parent environment not found")
		}
		return huma.Error500InternalServerError("failed to get parent environment")
	}
	if parent.ProjectID != projectID {
		return huma.Error404NotFound("parent environment not found")
	}
	if err := requireEnvironmentMatch(ctx, parent.ID); err != nil {
		return huma.Error404NotFound("parent environment not found")
	}
	return nil
}

func environmentResponse(env *domain.Environment, resolvedNames []string) EnvironmentResponse {
	if env == nil {
		return EnvironmentResponse{}
	}
	return EnvironmentResponse{
		ID:                   env.ID,
		ProjectID:            env.ProjectID,
		Name:                 env.Name,
		Slug:                 env.Slug,
		ParentID:             env.ParentID,
		IsStandard:           env.IsStandard,
		VariableKeys:         env.VariableKeys,
		ResolvedVariableKeys: resolvedNames,
		ArchivedAt:           env.ArchivedAt,
		KMSKeyARN:            env.KMSKeyARN,
		CreatedAt:            env.CreatedAt,
		UpdatedAt:            env.UpdatedAt,
	}
}

// ArchiveEnvironmentInput names the environment to archive or restore.
type ArchiveEnvironmentInput struct {
	EnvID string `path:"envID"`
}

// ArchiveEnvironmentOutput is the environment after the change.
type ArchiveEnvironmentOutput struct {
	Body EnvironmentResponse
}

func (s *Server) handleArchiveEnvironment(ctx context.Context, input *ArchiveEnvironmentInput) (*ArchiveEnvironmentOutput, error) {
	return s.setEnvironmentArchived(ctx, input.EnvID, s.projectService().ArchiveEnvironment, domain.AuditActionEnvironmentArchived)
}

func (s *Server) handleUnarchiveEnvironment(ctx context.Context, input *ArchiveEnvironmentInput) (*ArchiveEnvironmentOutput, error) {
	return s.setEnvironmentArchived(ctx, input.EnvID, s.projectService().UnarchiveEnvironment, domain.AuditActionEnvironmentUnarchived)
}

func (s *Server) setEnvironmentArchived(
	ctx context.Context,
	id string,
	change func(context.Context, store.TenantScope, string) (*domain.Environment, error),
	action string,
) (*ArchiveEnvironmentOutput, error) {
	scope, err := requestTenantScope(ctx)
	if err != nil {
		return nil, err
	}
	if err := requireEnvironmentMatch(ctx, id); err != nil {
		return nil, huma.Error404NotFound("environment not found")
	}
	env, err := change(ctx, scope, id)
	if err != nil {
		return nil, environmentAPIError(err, "archive")
	}
	s.emitAuditEvent(ctx, action, "environment", env.ID, map[string]any{"name": env.Name, "slug": env.Slug})
	return &ArchiveEnvironmentOutput{Body: environmentResponse(env, nil)}, nil
}

func environmentAPIError(err error, action string) error {
	switch {
	case errors.Is(err, projects.ErrSlugTaken):
		return huma.Error409Conflict("environment slug already in use in this project")
	case errors.Is(err, store.ErrEnvironmentParentNotFound):
		return huma.Error404NotFound("parent environment not found")
	case errors.Is(err, projects.ErrEnvironmentNotFound):
		return huma.Error404NotFound("environment not found")
	case errors.Is(err, projects.ErrProjectNotFound):
		return huma.Error404NotFound("project not found")
	case errors.Is(err, projects.ErrStandardEnvironmentProtected):
		return huma.Error403Forbidden("cannot delete standard environment")
	case errors.Is(err, store.ErrEnvironmentHasChildren):
		return huma.Error409Conflict("other environments inherit from this one")
	case errors.Is(err, projects.ErrEnvironmentInUse):
		return huma.Error409Conflict("jobs still run in this environment")
	case errors.Is(err, projects.ErrParentCycle):
		return huma.Error400BadRequest("environment cannot inherit from itself")
	case errors.Is(err, projects.ErrParentDepthExceeded):
		return huma.Error400BadRequest("environment inheritance is too deep")
	case errors.Is(err, projects.ErrSealUnavailable):
		slog.Error("sealing is unavailable", "action", action, "error", err)
		return huma.Error503ServiceUnavailable("variables cannot be sealed right now")
	}
	slog.Error("environment operation failed", "action", action, "error", err)
	return huma.Error500InternalServerError("failed to " + action + " environment")
}
