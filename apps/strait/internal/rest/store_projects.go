package rest

import (
	"context"
	"time"

	"strait/internal/domain"
	"strait/internal/store"
)

// The store of the projects area: projects, their settings and organization
// members, and the workers and deployment versions of a project.

// ProjectStore is what the project handlers need: the project, its state, settings
// and quota.
type ProjectStore interface {
	ProvisionProject(ctx context.Context, project *domain.Project, admit func(ctx context.Context) error) (bool, error)
	SetProjectSuspended(ctx context.Context, scope store.ProjectScope, suspended bool) (*domain.Project, error)
	GetProjectState(ctx context.Context, scope store.ProjectScope) (store.ProjectState, error)
	GetProjectSettings(ctx context.Context, scope store.ProjectScope) (domain.ProjectSettings, error)
	UpdateProjectSettings(ctx context.Context, scope store.ProjectScope, patch domain.ProjectSettingsPatch) error
	GetProject(ctx context.Context, scope store.ProjectScope) (*domain.Project, error)
	ListProjectsByOrg(ctx context.Context, org store.OrgScope) ([]domain.Project, error)
	ResolveOrgScope(ctx context.Context, orgID string) (store.OrgScope, error)
	DeleteProject(ctx context.Context, scope store.ProjectScope) error
	GetProjectQuota(ctx context.Context, scope store.ProjectScope) (*store.ProjectQuota, error)
	UpdateProjectDefaultRegion(ctx context.Context, scope store.ProjectScope, defaultRegion string) error
}

// OrgMemberStore changes and reads who belongs to an organization.
type OrgMemberStore interface {
	AddOrgMember(ctx context.Context, org store.OrgScope, userID string, role domain.OrgRole, readAt time.Time) error
	GetOrgMembership(ctx context.Context, scope store.ProjectScope, userID string) (domain.OrgMembership, error)
	RemoveOrgMember(ctx context.Context, org store.OrgScope, userID string, readAt time.Time) error
	SyncOrgMembers(ctx context.Context, org store.OrgScope, members []domain.OrgMember, readAt time.Time) ([]string, error)
}

// WorkerStore is what the worker read handlers need.
type WorkerStore interface {
	GetWorkerScoped(ctx context.Context, scope store.TenantScope, workerID string) (*domain.Worker, error)
	ListWorkersScoped(ctx context.Context, scope store.TenantScope, queueName string, limit, offset int) ([]domain.Worker, error)
	ListWorkerTasksByWorkerScoped(ctx context.Context, scope store.TenantScope, workerID string, status domain.WorkerTaskStatus, limit, offset int) ([]domain.WorkerTask, error)
}

// DeploymentStore is what the deployment version handlers need.
type DeploymentStore interface {
	CreateDeploymentVersion(ctx context.Context, deployment *domain.DeploymentVersion) error
	GetDeploymentVersionScoped(ctx context.Context, scope store.TenantScope, deploymentID string) (*domain.DeploymentVersion, error)
	ListDeploymentVersionsScoped(ctx context.Context, scope store.TenantScope, environment string, limit int, cursor *domain.PageCursor) ([]domain.DeploymentVersion, error)
	FinalizeDeploymentVersionScoped(ctx context.Context, scope store.TenantScope, deploymentID, manifestChecksum, updatedBy string) (*domain.DeploymentVersion, error)
	PromoteDeploymentVersionScoped(ctx context.Context, scope store.TenantScope, deploymentID, environment, updatedBy string) (*domain.DeploymentVersion, error)
	RollbackDeploymentVersionScoped(ctx context.Context, scope store.TenantScope, deploymentID, environment, updatedBy string) (*domain.DeploymentVersion, error)
}

var (
	_ ProjectStore    = (*store.Queries)(nil)
	_ OrgMemberStore  = (*store.Queries)(nil)
	_ WorkerStore     = (*store.Queries)(nil)
	_ DeploymentStore = (*store.Queries)(nil)
)

func (s *Server) projectStore() ProjectStore { return s.store }

func (s *Server) workerStore() WorkerStore { return s.store }

func (s *Server) deploymentStore() DeploymentStore { return s.store }
