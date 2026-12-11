package api

import (
	"context"
	"errors"
	"log/slog"

	"github.com/danielgtaylor/huma/v2"

	"strait/internal/crypto"
	"strait/internal/domain"
	"strait/internal/projects"
	"strait/internal/store"
)

// endpointOverrideVariable names the environment variable dispatch uses in
// place of a job's own endpoint.
const endpointOverrideVariable = "ENDPOINT_URL"

// requireVariableWrite holds an environment variable, which is a secret with no
// job, to the permission its environment route asks for: every job of the
// environment receives it, and ENDPOINT_URL moves where they are dispatched, so
// secrets:write alone is not enough.
func (s *Server) requireVariableWrite(ctx context.Context, jobID string) error {
	if jobID != "" {
		return nil
	}
	if !s.hasProjectPermission(ctx, domain.ScopeJobsWrite) {
		return huma.Error403Forbidden("environment variables require jobs:write")
	}
	return nil
}

type createSecretRequest struct {
	ProjectID   string `json:"project_id" validate:"required"`
	JobID       string `json:"job_id,omitempty"`
	Environment string `json:"environment,omitempty"`
	SecretKey   string `json:"secret_key" validate:"required"`
	Value       string `json:"value" validate:"required"`
}

// CreateSecretInput is the typed input for creating a secret.
type CreateSecretInput struct {
	Body createSecretRequest
}

// CreateSecretOutput is the typed output for creating a secret.
type CreateSecretOutput struct {
	Body *domain.JobSecret
}

func (s *Server) handleCreateSecret(ctx context.Context, input *CreateSecretInput) (*CreateSecretOutput, error) {
	req := input.Body

	if err := requireProjectMatch(ctx, req.ProjectID); err != nil {
		return nil, huma.Error403Forbidden("project_id does not match authenticated project")
	}
	if err := s.requireVariableWrite(ctx, req.JobID); err != nil {
		return nil, err
	}

	if req.Environment == "" {
		req.Environment = "production"
	}
	environmentID, err := s.resolveSecretEnvironment(ctx, req.ProjectID, req.Environment)
	if err != nil {
		return nil, err
	}
	if err := s.verifySecretJobEnvironment(ctx, req.ProjectID, req.JobID, environmentID); err != nil {
		return nil, err
	}

	if req.JobID == "" {
		if err := s.validateEnvironmentEndpointOverride(ctx, map[string]string{req.SecretKey: req.Value}); err != nil {
			return nil, err
		}
	}
	scope, err := requestScopeIn(ctx, req.ProjectID)
	if err != nil {
		return nil, err
	}
	secret := &domain.JobSecret{
		ProjectID:   req.ProjectID,
		JobID:       req.JobID,
		Environment: environmentID,
		SecretKey:   req.SecretKey,
		Value:       domain.NewSecretValue([]byte(req.Value)),
	}

	if err := s.projectService().CreateSecret(ctx, scope, secret); err != nil {
		return nil, secretAPIError(err, "create")
	}

	s.emitAuditEvent(ctx, domain.AuditActionSecretCreated, "secret", secret.ID, map[string]any{
		fieldSecretKey:   req.SecretKey,
		fieldJobID:       req.JobID,
		fieldEnvironment: environmentID,
	})

	return &CreateSecretOutput{Body: secret}, nil
}

func (s *Server) verifySecretJobEnvironment(ctx context.Context, projectID, jobID, environmentID string) error {
	if jobID == "" {
		return nil
	}
	job, err := s.tenantJob(ctx, jobID)
	if err != nil {
		if errors.Is(err, store.ErrJobNotFound) {
			return huma.Error404NotFound("job not found")
		}
		return internalError("failed to verify job", err)
	}
	if job == nil {
		return nil
	}
	if job.ProjectID != projectID {
		return huma.Error404NotFound("job not found")
	}
	if err := requireEnvironmentMatch(ctx, job.EnvironmentID); err != nil {
		return huma.Error404NotFound("job not found")
	}
	if job.EnvironmentID != "" && environmentID != job.EnvironmentID {
		return huma.Error403Forbidden("secret environment does not match job environment")
	}
	return nil
}

// ListSecretsInput is the typed input for listing secrets.
type ListSecretsInput struct {
	JobID       string `query:"job_id"`
	Environment string `query:"environment"`
	Limit       string `query:"limit"`
	Cursor      string `query:"cursor"`
}

// ListSecretsOutput is the typed output for listing secrets.
type ListSecretsOutput struct {
	Body PaginatedResponse
}

func (s *Server) handleListSecrets(ctx context.Context, input *ListSecretsInput) (*ListSecretsOutput, error) {
	projectID := projectIDFromContext(ctx)
	if projectID == "" {
		return nil, huma.Error400BadRequest("project_id is required")
	}

	limit, cursor, err := parsePaginationFromStrings(input.Limit, input.Cursor)
	if err != nil {
		return nil, huma.Error400BadRequest(err.Error())
	}

	environment := input.Environment
	if environmentIDFromContext(ctx) != "" || environment != "" {
		environment, err = s.resolveSecretEnvironment(ctx, projectID, environment)
		if err != nil {
			return nil, err
		}
	}

	scope, err := requestScopeIn(ctx, projectID)
	if err != nil {
		return nil, err
	}
	secrets, err := s.projectService().ListSecrets(ctx, scope, input.JobID, environment, limit+1, cursor)
	if err != nil {
		return nil, secretAPIError(err, "list")
	}

	s.emitAuditEvent(ctx, domain.AuditActionSecretListRead, "secret", "", map[string]any{
		fieldCount:       len(secrets),
		fieldJobID:       input.JobID,
		fieldEnvironment: environment,
	})

	return &ListSecretsOutput{Body: paginatedResult(secrets, limit, func(s domain.JobSecret) string {
		return rowCursor(s.CreatedAt, s.ID)
	})}, nil
}

// GetSecretInput is the typed input for reading a single secret.
type GetSecretInput struct {
	SecretID string `path:"secretID"`
}

// GetSecretOutput is the typed output for reading a single secret.
// The body never includes the encrypted or decrypted value.
type GetSecretOutput struct {
	Body *domain.JobSecret
}

// handleGetSecret returns metadata for a single secret scoped to the caller's
// project. The secret value is never included in the response. The read is
// audited as secret.read with secret_id + name (key) — no key material.
func (s *Server) handleGetSecret(ctx context.Context, input *GetSecretInput) (*GetSecretOutput, error) {
	_, secret, err := s.loadSecret(ctx, input.SecretID)
	if err != nil {
		return nil, err
	}

	s.emitAuditEvent(ctx, domain.AuditActionSecretRead, "secret", secret.ID, map[string]any{
		"secret_id":      secret.ID,
		fieldName:        secret.SecretKey,
		fieldSecretKey:   secret.SecretKey,
		fieldJobID:       secret.JobID,
		fieldEnvironment: secret.Environment,
	})

	return &GetSecretOutput{Body: secret}, nil
}

// DeleteSecretInput is the typed input for deleting a secret.
type DeleteSecretInput struct {
	SecretID string `path:"secretID"`
}

func (s *Server) handleDeleteSecret(ctx context.Context, input *DeleteSecretInput) (*struct{}, error) {
	scope, secret, err := s.loadSecret(ctx, input.SecretID)
	if err != nil {
		return nil, err
	}
	if err := s.requireVariableWrite(ctx, secret.JobID); err != nil {
		return nil, err
	}

	if err := s.projectService().DeleteSecret(ctx, scope, input.SecretID); err != nil {
		return nil, secretAPIError(err, "delete")
	}

	s.emitAuditEvent(ctx, domain.AuditActionSecretDeleted, "secret", input.SecretID, map[string]any{
		fieldSecretKey:   secret.SecretKey,
		fieldJobID:       secret.JobID,
		fieldEnvironment: secret.Environment,
	})

	return noBody[struct{}]()
}

func (s *Server) resolveSecretEnvironment(ctx context.Context, projectID, requested string) (string, error) {
	callerEnv := environmentIDFromContext(ctx)
	if requested == "" && callerEnv != "" {
		return callerEnv, nil
	}
	if requested == "" {
		requested = "production"
	}

	// The whole project is searched so a caller can name an environment by
	// slug; requireEnvironmentMatch below holds an environment-bound caller to
	// its own.
	scope, err := requestProjectScope(projectID)
	if err != nil {
		return "", err
	}
	envs, err := s.store.ListEnvironments(ctx, scope, 1000, nil)
	if err != nil {
		return "", internalError("failed to verify environment", err)
	}
	requestedID := canonicalID(requested)
	if len(envs) == 0 {
		if callerEnv != "" && requestedID != callerEnv {
			return "", huma.Error404NotFound("environment not found")
		}
		return requested, nil
	}

	return matchSecretEnvironment(ctx, envs, requested)
}

// matchSecretEnvironment finds the named environment, by id, slug or name,
// among those the caller may use.
func matchSecretEnvironment(ctx context.Context, envs []domain.Environment, requested string) (string, error) {
	requestedID := canonicalID(requested)
	for i := range envs {
		env := &envs[i]
		if env.ID == requestedID || env.Slug == requested || env.Name == requested {
			if err := requireEnvironmentMatch(ctx, env.ID); err != nil {
				return "", huma.Error404NotFound("environment not found")
			}
			return env.ID, nil
		}
	}
	return "", huma.Error404NotFound("environment not found")
}

// UpdateSecretInput is the typed input for replacing a secret's value.
type UpdateSecretInput struct {
	SecretID string `path:"secretID"`
	Body     updateSecretRequest
}

type updateSecretRequest struct {
	Value string `json:"value" validate:"required"`
}

// UpdateSecretOutput is the typed output for replacing a secret's value.
type UpdateSecretOutput struct {
	Body *domain.JobSecret
}

func (s *Server) handleUpdateSecret(ctx context.Context, input *UpdateSecretInput) (*UpdateSecretOutput, error) {
	scope, current, err := s.loadSecret(ctx, input.SecretID)
	if err != nil {
		return nil, err
	}
	if err := s.requireVariableWrite(ctx, current.JobID); err != nil {
		return nil, err
	}
	if current.JobID == "" {
		if err := s.validateEnvironmentEndpointOverride(ctx, map[string]string{current.SecretKey: input.Body.Value}); err != nil {
			return nil, err
		}
	}
	secret, err := s.projectService().UpdateSecret(ctx, scope, input.SecretID, crypto.NewSecretString(input.Body.Value))
	if err != nil {
		return nil, secretAPIError(err, "update")
	}
	s.emitAuditEvent(ctx, domain.AuditActionSecretUpdated, "secret", secret.ID, map[string]any{
		fieldSecretKey:   secret.SecretKey,
		fieldJobID:       secret.JobID,
		fieldEnvironment: secret.Environment,
	})
	return &UpdateSecretOutput{Body: secret}, nil
}

// loadSecret reads a secret of the caller's project and environment.
func (s *Server) loadSecret(ctx context.Context, id string) (store.TenantScope, *domain.JobSecret, error) {
	scope, err := requestTenantScope(ctx)
	if err != nil {
		return nil, nil, err
	}
	secret, err := s.projectService().Secret(ctx, scope, id)
	if err != nil {
		return nil, nil, secretAPIError(err, "get")
	}
	if err := requireProjectMatch(ctx, secret.ProjectID); err != nil {
		return nil, nil, huma.Error404NotFound("secret not found")
	}
	if err := requireEnvironmentMatch(ctx, secret.Environment); err != nil {
		return nil, nil, huma.Error404NotFound("secret not found")
	}
	return scope, secret, nil
}

func secretAPIError(err error, action string) error {
	switch {
	case errors.Is(err, projects.ErrSecretExists):
		return huma.Error409Conflict("a secret with this key already exists in this scope")
	case errors.Is(err, projects.ErrSecretNotFound):
		return huma.Error404NotFound("secret not found")
	case errors.Is(err, projects.ErrEnvironmentNotFound):
		return huma.Error404NotFound("environment not found")
	case errors.Is(err, projects.ErrProjectNotFound):
		return huma.Error404NotFound("project not found")
	case errors.Is(err, store.ErrJobNotFound):
		return huma.Error404NotFound("job not found")
	case errors.Is(err, projects.ErrSealUnavailable):
		slog.Error("sealing is unavailable", "action", action, fieldError, err)
		return huma.Error503ServiceUnavailable("secrets cannot be sealed right now")
	}
	return internalError("failed to "+action+" secret", err)
}
