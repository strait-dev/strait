package api

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"time"

	"github.com/danielgtaylor/huma/v2"

	"strait/internal/access"
	"strait/internal/bundle"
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
	ManifestFormat string          `json:"manifest_format" enum:"json,bundle" doc:"What the manifest is. A bundle is checked here, and a promote or a rollback applies it to the project. json, the default, is any document: Strait keeps it and never reads it."`
	Checksum       string          `json:"checksum" doc:"A checksum of your own, such as the one of the artifact. It is kept and not checked."`
	Strategy       string          `json:"strategy"`
	CanaryPercent  *int            `json:"canary_percent"`
	CanaryDuration string          `json:"canary_duration"`
}

type deploymentVersionMutationRequest struct {
	ProjectID   string `json:"project_id" validate:"required"`
	Environment string `json:"environment" validate:"required"`
}

type finalizeDeploymentVersionRequest struct {
	ProjectID        string `json:"project_id" validate:"required"`
	Environment      string `json:"environment" validate:"required"`
	ManifestChecksum string `json:"manifest_checksum,omitempty" doc:"The manifest_checksum you expect. The deployment is not finalized when its manifest has another one."`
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
	canaryDuration, err := canaryDurationOf(req.CanaryDuration)
	if err != nil {
		return nil, err
	}
	manifest := manifestOrEmpty(req.Manifest)
	format := cmp.Or(domain.DeploymentManifestFormat(req.ManifestFormat), domain.DeploymentManifestJSON)
	if err := s.checkDeploymentManifest(ctx, strategy, format, manifest); err != nil {
		return nil, err
	}
	deployment := &domain.DeploymentVersion{
		ProjectID: req.ProjectID, Environment: req.Environment, Runtime: req.Runtime,
		ArtifactURI: req.ArtifactURI, Manifest: manifest, ManifestFormat: format, Checksum: req.Checksum,
		Status: status, Strategy: strategy, CanaryPercent: req.CanaryPercent,
		CanaryDuration: canaryDuration, CreatedBy: actorFromContext(ctx), UpdatedBy: actorFromContext(ctx),
	}
	if err := s.deploymentStore().CreateDeploymentVersion(ctx, deployment); err != nil {
		return nil, internalError("failed to create deployment version", err)
	}
	s.emitAuditEvent(ctx, domain.AuditActionDeploymentVersionCreated, "deployment_version", deployment.ID, map[string]any{
		fieldEnvironment:  deployment.Environment,
		"runtime":         deployment.Runtime,
		"strategy":        string(deployment.Strategy),
		"manifest_format": string(deployment.ManifestFormat),
	})
	return &CreateDeploymentVersionOutput{Body: deployment}, nil
}

func canaryDurationOf(text string) (*time.Duration, error) {
	if text == "" {
		return nil, nil //nolint:nilnil // A deployment without a duration has none.
	}
	d, err := time.ParseDuration(text)
	if err != nil {
		return nil, huma.Error400BadRequest("invalid canary_duration: must be a valid Go duration string")
	}
	return &d, nil
}

func (s *Server) checkDeploymentManifest(
	ctx context.Context, strategy domain.DeploymentStrategy, format domain.DeploymentManifestFormat, manifest json.RawMessage,
) error {
	switch format {
	case domain.DeploymentManifestJSON:
		return nil
	case domain.DeploymentManifestBundle:
		return s.checkDeploymentBundle(ctx, strategy, manifest)
	default:
		return huma.Error400BadRequest("invalid manifest_format: must be \"json\" or \"bundle\"")
	}
}

// checkDeploymentBundle refuses a manifest that says it is a bundle and could not be promoted as one, so that a
// broken bundle is never kept as a plain document.
func (s *Server) checkDeploymentBundle(ctx context.Context, strategy domain.DeploymentStrategy, manifest json.RawMessage) error {
	if err := requireProjectWideScope(ctx, "a bundle"); err != nil {
		return err
	}
	if strategy == domain.DeploymentStrategyCanary {
		return huma.Error400BadRequest("canary strategy cannot be used with a bundle: a promote applies it to the whole project")
	}
	document, err := bundle.TextOfJSON(manifest)
	if err != nil {
		return bundleRefused(err)
	}
	desired, err := bundle.UnmarshalYAML([]byte(document))
	if err != nil {
		return bundleRefused(err)
	}
	if err := s.completeBundle(desired); err != nil {
		return err
	}
	// Who can read deployments reads the manifest, and it is stored in clear.
	if err := bundle.CheckSecretFree(desired); err != nil {
		return bundleRefused(err)
	}
	return nil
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
	Body         finalizeDeploymentVersionRequest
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
	deployment, err := s.deploymentStore().FinalizeDeploymentVersionScoped(ctx, scope, input.DeploymentID, req.ManifestChecksum, actorFromContext(ctx))
	if err != nil {
		return nil, deploymentError(err, "failed to finalize deployment version")
	}
	s.emitAuditEvent(ctx, domain.AuditActionDeploymentVersionFinalized, "deployment_version", deployment.ID, map[string]any{
		fieldEnvironment: deployment.Environment,
	})
	return &FinalizeDeploymentVersionOutput{Body: deployment}, nil
}

// PromotedDeployment is the deployment that is active now.
type PromotedDeployment struct {
	domain.DeploymentVersion

	Bundle *BundleResult `json:"bundle,omitempty" doc:"What the promote or rollback changed in the project. Present when the manifest is a bundle."`
}

type PromoteDeploymentVersionInput struct {
	DeploymentID string `path:"deploymentID"`
	Body         deploymentVersionMutationRequest
}

type PromoteDeploymentVersionOutput struct {
	Body *PromotedDeployment
}

func (s *Server) handlePromoteDeploymentVersion(ctx context.Context, input *PromoteDeploymentVersionInput) (*PromoteDeploymentVersionOutput, error) {
	promoted, err := s.moveDeployment(ctx, input.DeploymentID, input.Body, deploymentMove{
		to: s.deploymentStore().PromoteDeploymentVersionScoped, action: domain.AuditActionDeploymentVersionPromoted,
		failed: "failed to promote deployment version",
	})
	if err != nil {
		return nil, err
	}
	return &PromoteDeploymentVersionOutput{Body: promoted}, nil
}

type RollbackDeploymentVersionInput struct {
	DeploymentID string `path:"deploymentID"`
	Body         deploymentVersionMutationRequest
}

type RollbackDeploymentVersionOutput struct {
	Body *PromotedDeployment
}

func (s *Server) handleRollbackDeploymentVersion(ctx context.Context, input *RollbackDeploymentVersionInput) (*RollbackDeploymentVersionOutput, error) {
	promoted, err := s.moveDeployment(ctx, input.DeploymentID, input.Body, deploymentMove{
		to: s.deploymentStore().RollbackDeploymentVersionScoped, action: domain.AuditActionDeploymentVersionRolledBack,
		failed: "failed to rollback deployment version",
	})
	if err != nil {
		return nil, err
	}
	return &RollbackDeploymentVersionOutput{Body: promoted}, nil
}

// deploymentMove is a promote or a rollback.
type deploymentMove struct {
	to     func(ctx context.Context, scope store.TenantScope, deploymentID, environment, updatedBy string) (*domain.DeploymentVersion, error)
	action string
	failed string
}

// moveDeployment makes a deployment the active one of its environment label, and applies its bundle when it has one.
func (s *Server) moveDeployment(ctx context.Context, deploymentID string, req deploymentVersionMutationRequest, move deploymentMove) (*PromotedDeployment, error) {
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
	// No statement changes the manifest of a deployment or its format.
	target, err := s.deploymentStore().GetDeploymentVersionScoped(ctx, scope, deploymentID)
	if err != nil {
		return nil, deploymentError(err, move.failed)
	}
	if target.ManifestFormat == domain.DeploymentManifestBundle {
		return s.moveDeploymentWithBundle(ctx, target, req.Environment, move)
	}
	moved, err := move.to(ctx, scope, deploymentID, req.Environment, actorFromContext(ctx))
	if err != nil {
		return nil, deploymentError(err, move.failed)
	}
	s.emitAuditEvent(ctx, move.action, "deployment_version", deploymentID, deploymentMovedDetails(target, req.Environment))
	return &PromotedDeployment{DeploymentVersion: *moved}, nil
}

// moveDeploymentWithBundle moves the deployment and applies its bundle in one transaction, so the active deployment
// is always the one whose bundle was applied last (specs/bundle-apply). It asks for what the apply route asks for,
// before the transaction. No checksum of a seen diff is needed: what is applied is the manifest as it was finalized.
func (s *Server) moveDeploymentWithBundle(ctx context.Context, target *domain.DeploymentVersion, environment string, move deploymentMove) (*PromotedDeployment, error) {
	if err := s.authorizeContext(ctx, requestPermissions{s: s, fresh: true}, domain.ScopeJobsWrite, access.Resource{}); err != nil {
		return nil, accessError(err)
	}
	document, err := bundle.TextOfJSON(target.Manifest)
	if err != nil {
		return nil, internalError(move.failed, err)
	}
	desired, scope, err := s.openBundle(ctx, document, true)
	if err != nil {
		return nil, err
	}
	promoted := &PromotedDeployment{}
	err = s.inSavepoint(ctx, nil, func(ctx context.Context, _ store.DBTX) error {
		// The move takes the lock on the project's configuration alone, before anything else does.
		moved, err := move.to(ctx, scope, target.ID, environment, actorFromContext(ctx))
		if err != nil {
			return deploymentError(err, move.failed)
		}
		applied, err := s.writeBundle(ctx, scope, desired, anyDiff)
		if err != nil {
			return err
		}
		*promoted = PromotedDeployment{DeploymentVersion: *moved, Bundle: applied}
		if err := s.createRequiredAuditEvent(ctx, move.action, "deployment_version", target.ID, deploymentMovedDetails(target, environment)); err != nil {
			return internalError(move.failed, err)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return promoted, nil
}

// anyDiff takes whatever the bundle changes: nobody was shown a diff to compare it with.
func anyDiff([]bundle.DiffEntry) error { return nil }

func deploymentMovedDetails(target *domain.DeploymentVersion, environment string) map[string]any {
	return map[string]any{fieldEnvironment: environment, "manifest_format": string(target.ManifestFormat)}
}

// deploymentError answers a refusal of the store, and failed for anything else.
func deploymentError(err error, failed string) error {
	if taken, ok := errors.AsType[*store.DeploymentLabelTakenError](err); ok {
		return &typedAPIError{status: http.StatusConflict, cause: err, apiError: APIError{
			Code: ErrorCodeConflict,
			Message: fmt.Sprintf("environment %q already has an active deployment with a bundle, and each bundle covers the whole project: "+
				"promote a deployment without a bundle for %q first", taken.Environment, taken.Environment),
		}}
	}
	switch {
	case errors.Is(err, store.ErrDeploymentVersionNotFound):
		return huma.Error404NotFound("deployment version not found")
	case errors.Is(err, store.ErrDeploymentVersionNotFinalized):
		return huma.Error409Conflict("deployment version must be finalized before it is promoted")
	case errors.Is(err, store.ErrDeploymentManifestMismatch):
		return huma.Error409Conflict("manifest_checksum is not the checksum of the manifest: the deployment was not finalized")
	default:
		return internalError(failed, err)
	}
}
