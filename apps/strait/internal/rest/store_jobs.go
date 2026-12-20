package rest

import (
	"context"
	"time"

	"strait/internal/crypto"
	"strait/internal/domain"
	"strait/internal/store"
)

// The store of the jobs area: jobs, their groups, environments, secrets and
// dependencies.

// JobStore is what the job handlers need: jobs, their versions and their health.
type JobStore interface {
	CreateJob(ctx context.Context, job *domain.Job) error
	CreateJobWithinLimit(ctx context.Context, job *domain.Job) error
	LockJobCreate(ctx context.Context, scope store.ProjectScope) error
	GetJob(ctx context.Context, id string) (*domain.Job, error)
	GetJobScoped(ctx context.Context, scope store.TenantScope, id string) (*domain.Job, error)
	GetJobBySlug(ctx context.Context, scope store.TenantScope, slug string) (*domain.Job, error)
	ListJobs(ctx context.Context, scope store.TenantScope, limit int, cursor *domain.PageCursor) ([]domain.Job, error)
	UpdateJob(ctx context.Context, scope store.TenantScope, job *domain.Job) error
	DeleteJob(ctx context.Context, scope store.TenantScope, id string) error
	BatchUpdateJobsEnabled(ctx context.Context, scope store.TenantScope, ids []string, enabled bool) (int64, error)
	ListJobsByTag(ctx context.Context, scope store.TenantScope, tagKey, tagValue string, limit int, cursor *domain.PageCursor) ([]domain.Job, error)
	ListJobVersionsByJob(ctx context.Context, scope store.TenantScope, jobID string, limit int, cursor *domain.PageCursor) ([]domain.JobVersion, error)
	GetJobVersionByVersionID(ctx context.Context, scope store.TenantScope, jobID, versionID string) (*domain.JobVersion, error)
	GetJobHealthStatsScoped(ctx context.Context, scope store.ProjectScope, jobID string, since time.Time) (*store.JobHealthStats, error)
	PauseJob(ctx context.Context, scope store.TenantScope, id, reason string) error
	ResumeJob(ctx context.Context, scope store.TenantScope, id string) error
	UpdateJobEndpoint(ctx context.Context, scope store.TenantScope, jobID, endpointURL, fallbackURL, signingSecret string) error
}

// JobGroupStore is what the job group handlers need.
type JobGroupStore interface {
	CreateJobGroup(ctx context.Context, scope store.ProjectScope, group *domain.JobGroup) error
	GetJobGroup(ctx context.Context, scope store.ProjectScope, id string) (*domain.JobGroup, error)
	ListJobGroups(ctx context.Context, scope store.ProjectScope, limit int, cursor *domain.PageCursor) ([]domain.JobGroup, error)
	UpdateJobGroup(ctx context.Context, scope store.ProjectScope, group *domain.JobGroup) error
	DeleteJobGroup(ctx context.Context, scope store.ProjectScope, id string) error
	ListJobsByGroup(ctx context.Context, scope store.ProjectScope, groupID string, limit int, cursor *domain.PageCursor) ([]domain.Job, error)
	PauseJobsByGroup(ctx context.Context, scope store.ProjectScope, groupID string) error
	ResumeJobsByGroup(ctx context.Context, scope store.ProjectScope, groupID string) error
	GetJobGroupStats(ctx context.Context, scope store.ProjectScope, groupID string) (*store.JobGroupStats, error)
}

// EnvironmentStore is what the environment handlers need.
type EnvironmentStore interface {
	CreateEnvironment(ctx context.Context, scope store.ProjectScope, env *domain.Environment) error
	GetEnvironment(ctx context.Context, scope store.TenantScope, id string) (*domain.Environment, error)
	ListEnvironments(ctx context.Context, scope store.TenantScope, limit int, cursor *domain.PageCursor) ([]domain.Environment, error)
	UpdateEnvironment(ctx context.Context, scope store.TenantScope, env *domain.Environment) error
	DeleteEnvironment(ctx context.Context, scope store.TenantScope, id string) error
	GetResolvedEnvironmentVariables(ctx context.Context, scope store.TenantScope, id string) (map[string]string, error)
	ListResolvedEnvironmentVariableNames(ctx context.Context, scope store.TenantScope, id string) ([]string, error)
	ArchiveEnvironment(ctx context.Context, scope store.TenantScope, id string) (*domain.Environment, error)
	UnarchiveEnvironment(ctx context.Context, scope store.TenantScope, id string) (*domain.Environment, error)
}

// JobSecretStore is what the job secret handlers need.
type JobSecretStore interface {
	CreateJobSecret(ctx context.Context, scope store.TenantScope, secret *domain.JobSecret) error
	ListJobSecrets(ctx context.Context, scope store.TenantScope, jobID, environment string, limit int, cursor *domain.PageCursor) ([]domain.JobSecret, error)
	GetJobSecret(ctx context.Context, scope store.TenantScope, id string) (*domain.JobSecret, error)
	UpdateJobSecretValue(ctx context.Context, scope store.TenantScope, id string, value crypto.Secret) (*domain.JobSecret, error)
	DeleteJobSecret(ctx context.Context, scope store.TenantScope, id string) error
	ListJobSecretsByJob(ctx context.Context, scope store.ProjectScope, jobID, environment string) ([]domain.JobSecret, error)
}

// JobDependencyStore is what the job dependency handlers and the trigger's dependency
// gate need.
type JobDependencyStore interface {
	CreateJobDependency(ctx context.Context, dep *domain.JobDependency) error
	GetJobDependency(ctx context.Context, scope store.TenantScope, id string) (*domain.JobDependency, error)
	ListJobDependenciesScoped(ctx context.Context, scope store.ProjectScope, jobID string, limit int, cursor *domain.PageCursor) ([]domain.JobDependency, error)
	GetJobDependencyListVersionScoped(ctx context.Context, scope store.ProjectScope, jobID string) (int64, error)
	DeleteJobDependency(ctx context.Context, scope store.TenantScope, id string) error
	AreJobDependenciesSatisfied(ctx context.Context, run *domain.JobRun) (bool, error)
}

var (
	_ JobStore           = (*store.Queries)(nil)
	_ JobGroupStore      = (*store.Queries)(nil)
	_ EnvironmentStore   = (*store.Queries)(nil)
	_ JobSecretStore     = (*store.Queries)(nil)
	_ JobDependencyStore = (*store.Queries)(nil)
)

func (s *Server) jobStore() JobStore { return s.store }

func (s *Server) jobGroupStore() JobGroupStore { return s.store }

func (s *Server) environmentStore() EnvironmentStore { return s.store }

func (s *Server) jobSecretStore() JobSecretStore { return s.store }

func (s *Server) jobDependencyStore() JobDependencyStore { return s.store }
