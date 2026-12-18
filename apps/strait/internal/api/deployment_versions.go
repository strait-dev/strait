package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/danielgtaylor/huma/v2"

	"strait/internal/domain"
	"strait/internal/store"
)

type createDeploymentVersionRequest struct {
	ProjectID   string `json:"project_id" validate:"required"`
	Environment string `json:"environment" validate:"required"`
	Runtime     string `json:"runtime" validate:"required"`
	ArtifactURI string `json:"artifact_uri" validate:"required,url"`
	// Manifest is kept as it was sent, number for number.
	Manifest       json.RawMessage `json:"manifest"`
	Checksum       string          `json:"checksum"`
	Strategy       string          `json:"strategy"`
	CanaryPercent  *int            `json:"canary_percent"`
	CanaryDuration string          `json:"canary_duration"`
}

type deploymentVersionMutationRequest struct {
	ProjectID   string `json:"project_id" validate:"required"`
	Environment string `json:"environment" validate:"required"`
}

// manifestOrEmpty is the manifest, or an empty object when the request names none.
func manifestOrEmpty(manifest json.RawMessage) json.RawMessage {
	if len(manifest) == 0 || bytes.Equal(bytes.TrimSpace(manifest), []byte("null")) {
		return json.RawMessage(`{}`)
	}
	return manifest
}

type CreateDeploymentVersionInput struct {
	Body createDeploymentVersionRequest
}

type CreateDeploymentVersionOutput struct {
	Body *domain.DeploymentVersion
}

// requireDeploymentEnvironment keeps an environment-bound key from labelling
// or selecting a deployment for another environment. A project-wide caller
// keeps the deployment label as its environment string.
func (s *Server) requireDeploymentEnvironment(ctx context.Context, requested string) error {
	envID := environmentIDFromContext(ctx)
	if envID == "" {
		return nil
	}
	scope, err := requestTenantScope(ctx)
	if err != nil {
		return err
	}
	env, err := s.environmentStore().GetEnvironment(ctx, scope, envID)
	if err != nil {
		if errors.Is(err, store.ErrEnvironmentNotFound) {
			return huma.Error404NotFound("environment not found")
		}
		return internalError("failed to check deployment environment", err)
	}
	if env == nil || (requested != env.ID && requested != env.Slug && requested != env.Name) {
		return huma.Error404NotFound("environment not found")
	}
	return nil
}

func (s *Server) handleCreateDeploymentVersion(ctx context.Context, input *CreateDeploymentVersionInput) (*CreateDeploymentVersionOutput, error) {
	req := input.Body
	if err := requireNamedProject(ctx, req.ProjectID); err != nil {
		return nil, err
	}
	if err := s.requireDeploymentEnvironment(ctx, req.Environment); err != nil {
		return nil, err
	}
	status := domain.DeploymentVersionStatusDraft
	if req.Runtime == "" {
		req.Runtime = "node"
	}
	strategy := domain.DeploymentStrategyDirect
	if req.Strategy != "" {
		strategy = domain.DeploymentStrategy(req.Strategy)
		if !strategy.IsValid() {
			return nil, huma.Error400BadRequest("invalid strategy: must be \"direct\" or \"canary\"")
		}
	}
	if strategy == domain.DeploymentStrategyCanary {
		if !validCanaryPercent(req.CanaryPercent) {
			return nil, huma.Error400BadRequest("canary strategy requires canary_percent between 1 and 99")
		}
	}
	var canaryDuration *time.Duration
	if req.CanaryDuration != "" {
		d, parseErr := time.ParseDuration(req.CanaryDuration)
		if parseErr != nil {
			return nil, huma.Error400BadRequest("invalid canary_duration: must be a valid Go duration string")
		}
		canaryDuration = &d
	}
	manifest := manifestOrEmpty(req.Manifest)
	deployment := &domain.DeploymentVersion{
		ProjectID: req.ProjectID, Environment: req.Environment, Runtime: req.Runtime,
		ArtifactURI: req.ArtifactURI, Manifest: manifest, Checksum: req.Checksum,
		Status: status, Strategy: strategy, CanaryPercent: req.CanaryPercent,
		CanaryDuration: canaryDuration, CreatedBy: actorFromContext(ctx), UpdatedBy: actorFromContext(ctx),
	}
	if err := s.deploymentStore().CreateDeploymentVersion(ctx, deployment); err != nil {
		return nil, internalError("failed to create deployment version", err)
	}
	s.emitAuditEvent(ctx, domain.AuditActionDeploymentVersionCreated, "deployment_version", deployment.ID, map[string]any{
		fieldEnvironment: deployment.Environment,
		"runtime":        deployment.Runtime,
		"strategy":       string(deployment.Strategy),
	})
	return &CreateDeploymentVersionOutput{Body: deployment}, nil
}

func validCanaryPercent(percent *int) bool {
	return percent != nil && *percent >= 1 && *percent <= 99
}

type ListDeploymentVersionsInput struct {
	Environment string `query:"environment"`
	Limit       string `query:"limit"`
	Cursor      string `query:"cursor"`
}

type ListDeploymentVersionsOutput struct {
	Body PaginatedResponse
}

func (s *Server) handleListDeploymentVersions(ctx context.Context, input *ListDeploymentVersionsInput) (*ListDeploymentVersionsOutput, error) {
	projectID := projectIDFromContext(ctx)
	limit, cursor, err := parsePaginationFromStrings(input.Limit, input.Cursor)
	if err != nil {
		return nil, huma.Error400BadRequest(err.Error())
	}
	scope, err := requestScopeIn(ctx, projectID)
	if err != nil {
		return nil, err
	}
	versions, err := s.deploymentStore().ListDeploymentVersionsScoped(ctx, scope, input.Environment, limit+1, cursor)
	if err != nil {
		return nil, internalError("failed to list deployment versions", err)
	}
	return &ListDeploymentVersionsOutput{Body: paginatedResult(versions, limit, func(v domain.DeploymentVersion) string {
		return rowCursor(v.CreatedAt, v.ID)
	})}, nil
}

type FinalizeDeploymentVersionInput struct {
	DeploymentID string `path:"deploymentID"`
	Body         deploymentVersionMutationRequest
}

type FinalizeDeploymentVersionOutput struct {
	Body *domain.DeploymentVersion
}

func (s *Server) handleFinalizeDeploymentVersion(ctx context.Context, input *FinalizeDeploymentVersionInput) (*FinalizeDeploymentVersionOutput, error) {
	req := input.Body
	if err := requireNamedProject(ctx, req.ProjectID); err != nil {
		return nil, err
	}
	if err := s.requireDeploymentEnvironment(ctx, req.Environment); err != nil {
		return nil, err
	}
	scope, err := requestScopeIn(ctx, req.ProjectID)
	if err != nil {
		return nil, err
	}
	deployment, err := s.deploymentStore().FinalizeDeploymentVersionScoped(ctx, scope, input.DeploymentID, actorFromContext(ctx))
	if err != nil {
		if errors.Is(err, store.ErrDeploymentVersionNotFound) {
			return nil, huma.Error404NotFound("deployment version not found")
		}
		return nil, internalError("failed to finalize deployment version", err)
	}
	s.emitAuditEvent(ctx, domain.AuditActionDeploymentVersionFinalized, "deployment_version", deployment.ID, map[string]any{
		fieldEnvironment: deployment.Environment,
	})
	return &FinalizeDeploymentVersionOutput{Body: deployment}, nil
}

type PromoteDeploymentVersionInput struct {
	DeploymentID string `path:"deploymentID"`
	Body         deploymentVersionMutationRequest
}

type PromoteDeploymentVersionOutput struct {
	Body *domain.DeploymentVersion
}

//nolint:dupl // Promotion and rollback each keep their own project check, store call and audit action.
func (s *Server) handlePromoteDeploymentVersion(ctx context.Context, input *PromoteDeploymentVersionInput) (*PromoteDeploymentVersionOutput, error) {
	req := input.Body
	if err := requireNamedProject(ctx, req.ProjectID); err != nil {
		return nil, err
	}
	if err := s.requireDeploymentEnvironment(ctx, req.Environment); err != nil {
		return nil, err
	}
	scope, err := requestScopeIn(ctx, req.ProjectID)
	if err != nil {
		return nil, err
	}
	deployment, err := s.deploymentStore().PromoteDeploymentVersionScoped(ctx, scope, input.DeploymentID, req.Environment, actorFromContext(ctx))
	if err != nil {
		if errors.Is(err, store.ErrDeploymentVersionNotFound) {
			return nil, huma.Error404NotFound("deployment version not found")
		}
		if errors.Is(err, store.ErrDeploymentVersionNotFinalized) {
			return nil, huma.Error409Conflict("deployment version must be finalized before it is promoted")
		}
		return nil, internalError("failed to promote deployment version", err)
	}
	s.emitAuditEvent(ctx, domain.AuditActionDeploymentVersionPromoted, "deployment_version", deployment.ID, map[string]any{ //nolint:nilaway // a nil error from the promotion means promoted was scanned
		fieldEnvironment: req.Environment,
	})
	return &PromoteDeploymentVersionOutput{Body: deployment}, nil
}

type RollbackDeploymentVersionInput struct {
	DeploymentID string `path:"deploymentID"`
	Body         deploymentVersionMutationRequest
}

type RollbackDeploymentVersionOutput struct {
	Body *domain.DeploymentVersion
}

//nolint:dupl // Promotion and rollback each keep their own project check, store call and audit action.
func (s *Server) handleRollbackDeploymentVersion(ctx context.Context, input *RollbackDeploymentVersionInput) (*RollbackDeploymentVersionOutput, error) {
	req := input.Body
	if err := requireNamedProject(ctx, req.ProjectID); err != nil {
		return nil, err
	}
	if err := s.requireDeploymentEnvironment(ctx, req.Environment); err != nil {
		return nil, err
	}
	scope, err := requestScopeIn(ctx, req.ProjectID)
	if err != nil {
		return nil, err
	}
	deployment, err := s.deploymentStore().RollbackDeploymentVersionScoped(ctx, scope, input.DeploymentID, req.Environment, actorFromContext(ctx))
	if err != nil {
		if errors.Is(err, store.ErrDeploymentVersionNotFound) {
			return nil, huma.Error404NotFound("deployment version not found")
		}
		if errors.Is(err, store.ErrDeploymentVersionNotFinalized) {
			return nil, huma.Error409Conflict("deployment version must be finalized before it is promoted")
		}
		return nil, internalError("failed to rollback deployment version", err)
	}
	s.emitAuditEvent(ctx, domain.AuditActionDeploymentVersionRolledBack, "deployment_version", deployment.ID, map[string]any{ //nolint:nilaway // a nil error from the promotion means promoted was scanned
		fieldEnvironment: req.Environment,
	})
	return &RollbackDeploymentVersionOutput{Body: deployment}, nil
}
