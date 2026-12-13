package store

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel"

	"strait/internal/domain"
)

// Tenancy is scoped in the app. A scoped statement takes one of the scope
// values in this file, built by the code that authenticated the caller, and
// binds the scope's ids as parameters. A scope cannot be changed after it is
// made, and a zero or malformed one is refused before any statement is sent.
// Row level security stays underneath as a second layer.

var (
	// ErrMissingScope means a statement was asked for without the tenant it
	// belongs to.
	ErrMissingScope = errors.New("missing scope")
	// ErrScopeMismatch means a row names a tenant other than the one it is
	// being written under.
	ErrScopeMismatch = errors.New("row does not belong to the scope")
	// ErrEnvironmentNotAllowed means an environment-bound scope reached a table
	// whose rows belong to the whole project.
	ErrEnvironmentNotAllowed = errors.New("table is project-wide and takes no environment")
)

// TenantScope is a ProjectScope or a Scope: the tables that accept it are read
// by project-wide callers and by callers bound to one environment. No type
// outside this package can implement it.
type TenantScope interface {
	// ProjectID is the project every statement filters on.
	ProjectID() string
	// tenant returns the project and the environment, "" for a project-wide
	// scope.
	tenant() (projectID, environmentID string)
}

var (
	_ TenantScope = ProjectScope{}
	_ TenantScope = Scope{}
)

// ProjectScope is every environment of one project. Tables whose rows belong to
// the whole project take only this type.
type ProjectScope struct {
	projectID string
}

// NewProjectScope returns the scope of one project.
func NewProjectScope(projectID string) (ProjectScope, error) {
	if projectID == "" {
		return ProjectScope{}, fmt.Errorf("project scope: %w", ErrMissingScope)
	}
	return ProjectScope{projectID: projectID}, nil
}

// ProjectID implements TenantScope.
func (s ProjectScope) ProjectID() string { return s.projectID }

// Stamp fills the project id of a row about to be written, and refuses a row
// that already names another project.
func (s ProjectScope) Stamp(projectID *string) error {
	if err := checkStamp(keyProjectID, *projectID, s.projectID); err != nil {
		return err
	}
	*projectID = s.projectID
	return nil
}

func (s ProjectScope) tenant() (projectID, environmentID string) { return s.projectID, "" }

// Scope is one environment of one project.
type Scope struct {
	projectID     string
	environmentID string
}

// NewScope returns the scope of one environment. Both ids are required: a
// caller that spans environments uses NewProjectScope.
func NewScope(projectID, environmentID string) (Scope, error) {
	if projectID == "" || environmentID == "" {
		return Scope{}, fmt.Errorf("environment scope: %w", ErrMissingScope)
	}
	return Scope{projectID: projectID, environmentID: environmentID}, nil
}

// ProjectID implements TenantScope.
func (s Scope) ProjectID() string { return s.projectID }

// EnvironmentID is the environment every statement filters on.
func (s Scope) EnvironmentID() string { return s.environmentID }

// Stamp fills the tenant columns of a row about to be written, and refuses a
// row that already names another project or environment. Neither id changes
// when either is refused.
func (s Scope) Stamp(projectID, environmentID *string) error {
	if err := checkStamp(keyProjectID, *projectID, s.projectID); err != nil {
		return err
	}
	if err := checkStamp("environment_id", *environmentID, s.environmentID); err != nil {
		return err
	}
	*projectID, *environmentID = s.projectID, s.environmentID
	return nil
}

func (s Scope) tenant() (projectID, environmentID string) { return s.projectID, s.environmentID }

func checkStamp(column, have, want string) error {
	if want == "" {
		return fmt.Errorf("stamp %s: %w", column, ErrMissingScope)
	}
	if have != "" && have != want {
		return fmt.Errorf("stamp %s: %w", column, ErrScopeMismatch)
	}
	return nil
}

// ProjectOnly narrows scope for a table whose rows belong to the whole project.
// A caller bound to one environment is refused rather than widened.
func ProjectOnly(scope TenantScope) (ProjectScope, error) {
	if scope == nil {
		return ProjectScope{}, fmt.Errorf("project scope: %w", ErrMissingScope)
	}
	projectID, environmentID := scope.tenant()
	if environmentID != "" {
		return ProjectScope{}, ErrEnvironmentNotAllowed
	}
	return NewProjectScope(projectID)
}

// bindScope returns the ids a statement binds. environmentID is "" for a
// project-wide scope.
func bindScope(scope TenantScope) (projectID, environmentID string, err error) {
	if scope == nil {
		return "", "", ErrMissingScope
	}
	projectID, environmentID = scope.tenant()
	if projectID == "" {
		return "", "", ErrMissingScope
	}
	if err := checkScopeID(projectID); err != nil {
		return "", "", fmt.Errorf("scope project id: %w", err)
	}
	if environmentID != "" {
		if err := checkScopeID(environmentID); err != nil {
			return "", "", fmt.Errorf("scope environment id: %w", err)
		}
	}
	return projectID, environmentID, nil
}

// checkScopeID refuses a tenant id that is not a hyphenated UUID, or is the nil
// UUID that marks rows with no project.
func checkScopeID(id string) error {
	parsed, err := uuid.Parse(id)
	if err == nil && len(id) == len(uuid.Nil.String()) && parsed != uuid.Nil {
		return nil
	}
	return &domain.InvalidIDError{Reason: domain.IDBadCharacter}
}

// inEnvironment is the condition that keeps an environment-bound scope to the
// rows pinned to its environment. A project-wide scope adds none, so it reaches
// the rows of every environment and the ones of the whole project. It is a plain
// equality so that an index led by (project_id, environment_id) can serve it.
func inEnvironment(args *sqlArgs, column, environmentID string) string {
	if environmentID == "" {
		return ""
	}
	return " AND " + column + " = " + args.add(environmentID)
}

// liveProject is the clause that hides the rows of a soft-deleted project until
// the purge removes them. param is the placeholder already bound to the scope's
// project id.
func liveProject(param string) string {
	return `NOT EXISTS (SELECT 1 FROM projects gone WHERE gone.id = ` + param + ` AND gone.deleted_at IS NOT NULL)`
}

// getProjectIsLive says whether the project is not soft-deleted. A read that spans many statements asks
// once, where a read of one statement holds liveProject in it.
func (q *Queries) getProjectIsLive(ctx context.Context, projectID string) (bool, error) {
	var live bool
	if err := q.db.QueryRow(ctx, `SELECT `+liveProject("$1"), projectID).Scan(&live); err != nil {
		return false, fmt.Errorf("check project is live: %w", err)
	}
	return live, nil
}

// OrgScope is the live projects of one organization, for reads that span them.
// It is resolved only after the caller's right to read the organization has
// been checked.
type OrgScope struct {
	orgID      string
	projectIDs []string
}

// NewOrgScope returns the scope of an organization whose live projects are
// projectIDs. An organization with no project is a valid scope that reads
// nothing.
func NewOrgScope(orgID string, projectIDs ...string) (OrgScope, error) {
	if orgID == "" {
		return OrgScope{}, fmt.Errorf("organization scope: %w", ErrMissingScope)
	}
	return OrgScope{orgID: orgID, projectIDs: append([]string{}, projectIDs...)}, nil
}

// OrgID is the organization the scope was built for.
func (s OrgScope) OrgID() string { return s.orgID }

// ProjectIDs is a copy of the organization's projects.
func (s OrgScope) ProjectIDs() []string { return slices.Clone(s.projectIDs) }

// ResolveOrgScope loads the live projects of one organization.
func (q *Queries) ResolveOrgScope(ctx context.Context, orgID string) (OrgScope, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ResolveOrgScope")
	defer span.End()

	if orgID == "" {
		return OrgScope{}, fmt.Errorf("organization scope: %w", ErrMissingScope)
	}
	rows, err := q.db.Query(ctx, `
		SELECT id::text
		FROM projects
		WHERE org_id = org_id_of($1) AND deleted_at IS NULL
		ORDER BY id`, orgID)
	if err != nil {
		return OrgScope{}, fmt.Errorf("resolve organization scope: %w", err)
	}
	defer rows.Close()

	var projectIDs []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return OrgScope{}, fmt.Errorf("resolve organization scope scan: %w", err)
		}
		projectIDs = append(projectIDs, id)
	}
	if err := rows.Err(); err != nil {
		return OrgScope{}, fmt.Errorf("resolve organization scope rows: %w", err)
	}
	return NewOrgScope(orgID, projectIDs...)
}

// bindOrgScope returns the project ids a statement binds as uuid[].
func bindOrgScope(scope OrgScope) ([]string, error) {
	if scope.orgID == "" {
		return nil, ErrMissingScope
	}
	return scope.ProjectIDs(), nil
}

// SystemScope is the whole database. Background jobs use it for scans that
// cross projects, such as expiry sweeps. Request handlers never build one.
type SystemScope struct {
	job string
}

// NewSystemScope names the background job that reads across projects.
func NewSystemScope(job string) SystemScope { return SystemScope{job: job} }

// Job is the background job the scope was built for.
func (s SystemScope) Job() string { return s.job }

func bindSystemScope(scope SystemScope) error {
	if scope.job == "" {
		return ErrMissingScope
	}
	return nil
}
