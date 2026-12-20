package rest

import (
	"context"
	"encoding/json"
	"net/http"
	"time"

	"github.com/danielgtaylor/huma/v2"

	"strait/internal/domain"
	"strait/internal/store"
)

// singleReadStore is what the reads of one thing that a list already shows need of the store.
type singleReadStore interface {
	GetDeploymentVersionScoped(ctx context.Context, scope store.TenantScope, deploymentID string) (*domain.DeploymentVersion, error)
	GetAPIKeyByID(ctx context.Context, scope store.ProjectScope, id string) (*domain.APIKey, error)
	GetMemberRoleScoped(ctx context.Context, scope store.ProjectScope, userID string) (*domain.ProjectMemberRole, error)
}

var _ singleReadStore = (*store.Queries)(nil)

// singleReadsAPI reads one deployment, one API key and one member.
type singleReadsAPI struct{ s *Server }

func (a singleReadsAPI) register(t *Table) {
	Add(t, Op[getDeploymentInput, getDeploymentOutput]{
		ID: "get-deployment", Method: http.MethodGet, Path: "/v2/deployments/{deployment_id}",
		Summary: "Get a deployment", Tag: tagDeployments,
		Plane: PlaneCustomer, NeedsProject: true, Permission: Needs(domain.PermissionDeploymentsRead),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeRateLimited, CodeInternalError},
		Handle: a.deployment,
	})

	Add(t, Op[getAPIKeyInput, getAPIKeyOutput]{
		ID: "get-api-key", Method: http.MethodGet, Path: "/v2/api-keys/{api_key_id}",
		Summary: "Get an API key", Tag: tagAPIKeys,
		Description: "Returns an API key of the project with its permissions and dates, never the key.",
		Plane:       PlaneCustomer, NeedsProject: true, Permission: Needs(domain.PermissionAPIKeysManage),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeRateLimited, CodeInternalError},
		Handle: a.apiKey,
	})

	Add(t, Op[getMemberInput, getMemberOutput]{
		ID: "get-member", Method: http.MethodGet, Path: pathMember,
		Summary: "Get a member", Tag: tagRBAC,
		Description: "Returns the role of one person in the project.",
		Plane:       PlaneCustomer, NeedsProject: true, Permission: Needs(domain.PermissionRBACManage),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeRateLimited, CodeInternalError},
		Handle: a.member,
	})
}

// DeploymentResponse is a deployment.
type DeploymentResponse struct {
	ID               string                          `json:"id"`
	ProjectID        string                          `json:"project_id"`
	Environment      string                          `json:"environment" doc:"The label of the environment that the deployment is for."`
	Runtime          string                          `json:"runtime"`
	ArtifactURI      string                          `json:"artifact_uri"`
	Manifest         json.RawMessage                 `json:"manifest,omitempty"`
	ManifestFormat   domain.DeploymentManifestFormat `json:"manifest_format" enum:"json,bundle"`
	ManifestChecksum string                          `json:"manifest_checksum" doc:"Made by the server."`
	Checksum         string                          `json:"checksum,omitempty" doc:"The caller's own, of the artifact."`
	Status           domain.DeploymentVersionStatus  `json:"status"`
	Strategy         domain.DeploymentStrategy       `json:"strategy"`

	CanaryPercent      *int   `json:"canary_percent,omitempty"`
	CanaryDurationSecs *int64 `json:"canary_duration_secs,omitempty"`

	FinalizedAt              *time.Time `json:"finalized_at,omitempty"`
	PromotedAt               *time.Time `json:"promoted_at,omitempty"`
	ReplacedDeploymentID     string     `json:"replaced_deployment_id,omitempty" doc:"The deployment that was active when this one was promoted."`
	RollbackFromDeploymentID string     `json:"rollback_from_deployment_id,omitempty" doc:"The deployment that was active when a rollback went to this one."`
	CreatedBy                string     `json:"created_by,omitempty"`
	UpdatedBy                string     `json:"updated_by,omitempty"`
	CreatedAt                time.Time  `json:"created_at"`
	UpdatedAt                time.Time  `json:"updated_at"`
}

// MemberResponse is the role of a person in a project.
type MemberResponse struct {
	ID        string    `json:"id" doc:"The id of the role assignment."`
	UserID    string    `json:"user_id"`
	ProjectID string    `json:"project_id"`
	RoleID    string    `json:"role_id"`
	GrantedBy string    `json:"granted_by,omitempty"`
	CreatedAt time.Time `json:"created_at"`
}

type getDeploymentInput struct {
	ID string `path:"deployment_id"`
}

type getDeploymentOutput struct{ Body *DeploymentResponse }

type getAPIKeyInput struct {
	ID string `path:"api_key_id"`
}

type getAPIKeyOutput struct{ Body *APIKey }

type getMemberInput struct {
	UserID string `path:"user_id"`
}

type getMemberOutput struct{ Body *MemberResponse }

func deploymentResponse(d *domain.DeploymentVersion) *DeploymentResponse {
	shown := &DeploymentResponse{
		ID: d.ID, ProjectID: d.ProjectID,
		Environment: d.Environment, Runtime: d.Runtime, ArtifactURI: d.ArtifactURI, Manifest: d.Manifest, ManifestFormat: d.ManifestFormat,
		ManifestChecksum: d.ManifestChecksum, Checksum: d.Checksum, Status: d.Status, Strategy: d.Strategy, CanaryPercent: d.CanaryPercent,
		FinalizedAt: d.FinalizedAt, PromotedAt: d.PromotedAt, ReplacedDeploymentID: d.ReplacedDeployment,
		RollbackFromDeploymentID: d.RollbackFromDeployment,
		CreatedBy:                d.CreatedBy, UpdatedBy: d.UpdatedBy, CreatedAt: d.CreatedAt, UpdatedAt: d.UpdatedAt,
	}
	if d.CanaryDuration != nil {
		shown.CanaryDurationSecs = new(int64(d.CanaryDuration.Seconds()))
	}
	return shown
}

func (a singleReadsAPI) deployment(ctx context.Context, input *getDeploymentInput) (*getDeploymentOutput, error) {
	reads, scope, err := areaRead[singleReadStore](ctx, a.s)
	if err != nil {
		return nil, err
	}
	found, err := reads.GetDeploymentVersionScoped(ctx, scope, input.ID) //nolint:nilaway // areaRead gives a store whenever it gives no error.
	if err != nil {
		return nil, lookupError(err, store.ErrDeploymentVersionNotFound, "deployment version not found", "failed to get deployment")
	}
	return &getDeploymentOutput{Body: deploymentResponse(found)}, nil
}

func (a singleReadsAPI) apiKey(ctx context.Context, input *getAPIKeyInput) (*getAPIKeyOutput, error) {
	reads, err := areaStoreOf[singleReadStore](a.s.store)
	if err != nil {
		return nil, err
	}
	scope, err := requestProjectScope(projectIDFromContext(ctx))
	if err != nil {
		return nil, err
	}
	key, err := ownedAPIKey(ctx, reads, scope, input.ID)
	if err != nil {
		return nil, err
	}
	// The read of a key is recorded as the list of them is.
	a.s.emitAuditEvent(ctx, domain.AuditActionAPIKeyListRead, fieldAPIKey, input.ID, map[string]any{fieldCount: 1})
	return &getAPIKeyOutput{Body: redactedAPIKey(key)}, nil
}

func (a singleReadsAPI) member(ctx context.Context, input *getMemberInput) (*getMemberOutput, error) {
	if err := requireProjectWideScope(ctx, "member management"); err != nil {
		return nil, err
	}
	reads, err := areaStoreOf[singleReadStore](a.s.store)
	if err != nil {
		return nil, err
	}
	scope, err := requestProjectScope(projectIDFromContext(ctx))
	if err != nil {
		return nil, err
	}
	member, err := reads.GetMemberRoleScoped(ctx, scope, input.UserID)
	if err != nil {
		return nil, internalError("failed to get member", err)
	}
	if member == nil || requireProjectMatch(ctx, member.ProjectID) != nil {
		return nil, huma.Error404NotFound("member not found")
	}
	return &getMemberOutput{Body: memberResponse(member)}, nil
}

func memberResponse(m *domain.ProjectMemberRole) *MemberResponse {
	return &MemberResponse{ID: m.ID, UserID: m.UserID, ProjectID: m.ProjectID, RoleID: m.RoleID, GrantedBy: m.GrantedBy, CreatedAt: m.CreatedAt}
}
