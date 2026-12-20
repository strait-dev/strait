package projects

import (
	"context"
	"fmt"
	"time"

	"strait/internal/crypto"
	"strait/internal/domain"
	"strait/internal/store"
)

// Store is what the Service needs from the database. Every change it makes
// publishes its event in the same transaction.
type Store interface {
	ProvisionProject(ctx context.Context, project *domain.Project, admit func(ctx context.Context) error) (bool, error)
	GetProject(ctx context.Context, scope store.ProjectScope) (*domain.Project, error)
	ListProjectsByOrg(ctx context.Context, org store.OrgScope) ([]domain.Project, error)
	DeleteProject(ctx context.Context, scope store.ProjectScope) error
	SetProjectSuspended(ctx context.Context, scope store.ProjectScope, suspended bool) (*domain.Project, error)
	GetProjectState(ctx context.Context, scope store.ProjectScope) (store.ProjectState, error)
	GetProjectSettings(ctx context.Context, scope store.ProjectScope) (domain.ProjectSettings, error)
	UpdateProjectSettings(ctx context.Context, scope store.ProjectScope, patch domain.ProjectSettingsPatch) error

	CreateEnvironment(ctx context.Context, scope store.ProjectScope, env *domain.Environment) error
	GetEnvironment(ctx context.Context, scope store.TenantScope, id string) (*domain.Environment, error)
	ListEnvironments(ctx context.Context, scope store.TenantScope, limit int, cursor *domain.PageCursor) ([]domain.Environment, error)
	UpdateEnvironment(ctx context.Context, scope store.TenantScope, env *domain.Environment) error
	DeleteEnvironment(ctx context.Context, scope store.TenantScope, id string) error
	ArchiveEnvironment(ctx context.Context, scope store.TenantScope, id string) (*domain.Environment, error)
	UnarchiveEnvironment(ctx context.Context, scope store.TenantScope, id string) (*domain.Environment, error)
	ListResolvedEnvironmentVariableNames(ctx context.Context, scope store.TenantScope, id string) ([]string, error)
	GetResolvedEnvironmentVariables(ctx context.Context, scope store.TenantScope, id string) (map[string]string, error)

	CreateJobSecret(ctx context.Context, scope store.TenantScope, secret *domain.JobSecret) error
	GetJobSecret(ctx context.Context, scope store.TenantScope, id string) (*domain.JobSecret, error)
	ListJobSecrets(ctx context.Context, scope store.TenantScope, jobID, environment string, limit int, cursor *domain.PageCursor) ([]domain.JobSecret, error)
	UpdateJobSecretValue(ctx context.Context, scope store.TenantScope, id string, value crypto.Secret) (*domain.JobSecret, error)
	DeleteJobSecret(ctx context.Context, scope store.TenantScope, id string) error
	ListJobSecretsByJob(ctx context.Context, scope store.ProjectScope, jobID, environment string) ([]domain.JobSecret, error)

	AddOrgMember(ctx context.Context, org store.OrgScope, userID string, role domain.OrgRole, readAt time.Time) error
	RemoveOrgMember(ctx context.Context, org store.OrgScope, userID string, readAt time.Time) error
	SyncOrgMembers(ctx context.Context, org store.OrgScope, members []domain.OrgMember, readAt time.Time) ([]string, error)
	AssignMemberRole(ctx context.Context, member *domain.ProjectMemberRole) error
}

var _ Store = (*store.Queries)(nil)

// Service creates and changes projects, their settings, environments, secrets,
// and members.
type Service struct {
	store Store
}

// NewService returns a Service over s.
func NewService(s Store) Service {
	return Service{store: s}
}

// CreateProject creates a project in its organization with its three standard
// environments and system roles, all or nothing. A project deleted under the
// same slug within domain.ProjectReviveWindow is revived, and project then
// holds its id. admit is the deployment's limit check; its refusal is returned
// as ErrLimitReached.
func (s Service) CreateProject(ctx context.Context, project *domain.Project, admit func(ctx context.Context) error) (revived bool, err error) {
	var gated func(ctx context.Context) error
	if admit != nil {
		gated = func(ctx context.Context) error {
			if err := admit(ctx); err != nil {
				return fmt.Errorf("%w: %w", ErrLimitReached, err)
			}
			return nil
		}
	}
	revived, err = s.store.ProvisionProject(ctx, project, gated)
	return revived, typed(err)
}

// Project returns a live project.
func (s Service) Project(ctx context.Context, scope store.ProjectScope) (*domain.Project, error) {
	p, err := s.store.GetProject(ctx, scope)
	return p, typed(err)
}

// ListProjects returns an organization's live projects.
func (s Service) ListProjects(ctx context.Context, org store.OrgScope) ([]domain.Project, error) {
	list, err := s.store.ListProjectsByOrg(ctx, org)
	return list, typed(err)
}

// DeleteProject soft-deletes a project. It refuses with ErrActiveRuns while
// runs of the project are unfinished.
func (s Service) DeleteProject(ctx context.Context, scope store.ProjectScope) error {
	return typed(s.store.DeleteProject(ctx, scope))
}

// SetSuspended suspends a project or lifts its suspension.
func (s Service) SetSuspended(ctx context.Context, scope store.ProjectScope, suspended bool) (*domain.Project, error) {
	p, err := s.store.SetProjectSuspended(ctx, scope, suspended)
	return p, typed(err)
}

// RequireWritable refuses new runs and writes: ErrProjectSuspended for a
// suspended project, ErrProjectNotFound for a deleted one.
func (s Service) RequireWritable(ctx context.Context, scope store.ProjectScope) error {
	state, err := s.store.GetProjectState(ctx, scope)
	if err != nil {
		return typed(err)
	}
	return CheckWritable(state)
}

// CheckWritable is RequireWritable's rule for a state the caller already holds.
func CheckWritable(state store.ProjectState) error {
	switch {
	case state.Deleted:
		return ErrProjectNotFound
	case state.Suspended:
		return ErrProjectSuspended
	}
	return nil
}

// Settings returns a project's settings.
func (s Service) Settings(ctx context.Context, scope store.ProjectScope) (domain.ProjectSettings, error) {
	settings, err := s.store.GetProjectSettings(ctx, scope)
	return settings, typed(err)
}

// UpdateSettings checks and applies a patch. Out of range values are
// ErrInvalidSettings.
func (s Service) UpdateSettings(ctx context.Context, scope store.ProjectScope, patch domain.ProjectSettingsPatch) error {
	if err := patch.Validate(); err != nil {
		return err
	}
	return typed(s.store.UpdateProjectSettings(ctx, scope, patch))
}

// CreateEnvironment adds an environment, sealing its variables.
func (s Service) CreateEnvironment(ctx context.Context, scope store.ProjectScope, env *domain.Environment) error {
	return typedWrite(s.store.CreateEnvironment(ctx, scope, env))
}

// Environment returns an environment with the names of its variables.
func (s Service) Environment(ctx context.Context, scope store.TenantScope, id string) (*domain.Environment, error) {
	env, err := s.store.GetEnvironment(ctx, scope, id)
	return env, typed(err)
}

// ListEnvironments lists a project's environments.
func (s Service) ListEnvironments(ctx context.Context, scope store.TenantScope, limit int, cursor *domain.PageCursor) ([]domain.Environment, error) {
	list, err := s.store.ListEnvironments(ctx, scope, limit, cursor)
	return list, typed(err)
}

// UpdateEnvironment changes an environment. A non-nil Variables replaces its
// variables.
func (s Service) UpdateEnvironment(ctx context.Context, scope store.TenantScope, env *domain.Environment) error {
	return typedWrite(s.store.UpdateEnvironment(ctx, scope, env))
}

// DeleteEnvironment removes an environment that is not standard, has no child
// environments, and has no jobs.
func (s Service) DeleteEnvironment(ctx context.Context, scope store.TenantScope, id string) error {
	return typed(s.store.DeleteEnvironment(ctx, scope, id))
}

// ArchiveEnvironment pauses an environment's jobs and schedules, keeping its
// secrets.
func (s Service) ArchiveEnvironment(ctx context.Context, scope store.TenantScope, id string) (*domain.Environment, error) {
	env, err := s.store.ArchiveEnvironment(ctx, scope, id)
	return env, typed(err)
}

// UnarchiveEnvironment undoes ArchiveEnvironment.
func (s Service) UnarchiveEnvironment(ctx context.Context, scope store.TenantScope, id string) (*domain.Environment, error) {
	env, err := s.store.UnarchiveEnvironment(ctx, scope, id)
	return env, typed(err)
}

// VariableNames names an environment's variables, inherited ones included.
func (s Service) VariableNames(ctx context.Context, scope store.TenantScope, id string) ([]string, error) {
	names, err := s.store.ListResolvedEnvironmentVariableNames(ctx, scope, id)
	return names, typed(err)
}

// OpenVariables opens an environment's variables, inherited ones included.
func (s Service) OpenVariables(ctx context.Context, scope store.TenantScope, id string) (map[string]string, error) {
	values, err := s.store.GetResolvedEnvironmentVariables(ctx, scope, id)
	return values, typedRead(err)
}

// CreateSecret seals and stores a secret.
func (s Service) CreateSecret(ctx context.Context, scope store.TenantScope, secret *domain.JobSecret) error {
	return typedWrite(s.store.CreateJobSecret(ctx, scope, secret))
}

// Secret returns a secret's name and metadata.
func (s Service) Secret(ctx context.Context, scope store.TenantScope, id string) (*domain.JobSecret, error) {
	secret, err := s.store.GetJobSecret(ctx, scope, id)
	return secret, typed(err)
}

// ListSecrets lists names and metadata.
func (s Service) ListSecrets(ctx context.Context, scope store.TenantScope, jobID, environment string, limit int, cursor *domain.PageCursor) ([]domain.JobSecret, error) {
	list, err := s.store.ListJobSecrets(ctx, scope, jobID, environment, limit, cursor)
	return list, typed(err)
}

// UpdateSecret replaces a secret's value, sealed under the current key.
func (s Service) UpdateSecret(ctx context.Context, scope store.TenantScope, id string, value crypto.Secret) (*domain.JobSecret, error) {
	secret, err := s.store.UpdateJobSecretValue(ctx, scope, id, value)
	return secret, typedWrite(err)
}

// DeleteSecret removes a secret.
func (s Service) DeleteSecret(ctx context.Context, scope store.TenantScope, id string) error {
	return typed(s.store.DeleteJobSecret(ctx, scope, id))
}

// OpenJobSecrets opens the secrets a job's dispatch carries.
func (s Service) OpenJobSecrets(ctx context.Context, scope store.ProjectScope, jobID, environment string) ([]domain.JobSecret, error) {
	list, err := s.store.ListJobSecretsByJob(ctx, scope, jobID, environment)
	return list, typedRead(err)
}

// AddMember records that a user belongs to an organization with a role, or changes the role of a member. readAt is when
// the caller read the membership in its own database, by the clock of that database. What was read before something
// that was applied is refused with ErrMembersOutdated and changes nothing: the caller reads again. ErrMembersReadAt
// refuses a readAt that is missing or more than five minutes ahead of our clock.
func (s Service) AddMember(ctx context.Context, org store.OrgScope, userID string, role domain.OrgRole, readAt time.Time) error {
	return typed(s.store.AddOrgMember(ctx, org, userID, role, readAt))
}

// RemoveMember ends a user's membership and every grant they hold in the organization's projects. readAt is as for
// AddMember.
func (s Service) RemoveMember(ctx context.Context, org store.OrgScope, userID string, readAt time.Time) error {
	return typed(s.store.RemoveOrgMember(ctx, org, userID, readAt))
}

// SyncMembers makes the organization's members exactly the given list and returns the users it removed. readAt is when
// the caller read the list, as for AddMember. The same list again changes nothing.
func (s Service) SyncMembers(ctx context.Context, org store.OrgScope, members []domain.OrgMember, readAt time.Time) ([]string, error) {
	removed, err := s.store.SyncOrgMembers(ctx, org, members, readAt)
	return removed, typed(err)
}

// AssignRole gives a user a role in a project. A user outside the project's
// organization is refused with ErrNotOrgMember.
func (s Service) AssignRole(ctx context.Context, member *domain.ProjectMemberRole) error {
	return typed(s.store.AssignMemberRole(ctx, member))
}
