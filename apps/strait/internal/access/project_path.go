package access

import (
	"context"
	"errors"
	"fmt"

	"strait/internal/domain"
	"strait/internal/store"
)

// ProjectAction is what a request does to a project it names.
type ProjectAction int

// The zero value names no action and is refused.
const (
	ProjectRead ProjectAction = iota + 1
	ProjectDelete
	ProjectSuspend
	ProjectSettingsRead
	ProjectSettingsWrite
	ProjectUsageRead
	ProjectBudget
)

// projectRule is how one action departs from the rule of ProjectPaths.Scope.
type projectRule struct {
	// secretOnly admits the management secret and nobody else.
	secretOnly bool
	// secretNeedsNoProject lets the management secret act without naming the
	// project it acts in.
	secretNeedsNoProject bool
	// organizationKeys lets an organization-wide key name any project of its
	// organization.
	organizationKeys bool
	// projectWide refuses a caller bound to one environment.
	projectWide bool
	// liveProject refuses a caller whose own project is gone or belongs to no
	// organization.
	liveProject bool
}

var projectRules = map[ProjectAction]projectRule{
	ProjectRead:          {secretNeedsNoProject: true, organizationKeys: true},
	ProjectDelete:        {secretNeedsNoProject: true, projectWide: true},
	ProjectSuspend:       {secretNeedsNoProject: true, projectWide: true, secretOnly: true},
	ProjectSettingsRead:  {organizationKeys: true, liveProject: true},
	ProjectSettingsWrite: {organizationKeys: true, liveProject: true, projectWide: true},
	ProjectUsageRead:     {organizationKeys: true, liveProject: true},
	ProjectBudget:        {organizationKeys: true, liveProject: true, projectWide: true},
}

// ProjectReader reads which organization a project belongs to.
type ProjectReader interface {
	GetProject(ctx context.Context, scope store.ProjectScope) (*domain.Project, error)
}

var _ ProjectReader = (*store.Queries)(nil)

// ProjectPaths is the one rule for a request that names a project.
type ProjectPaths struct {
	Store ProjectReader
}

// Scope returns the store scope of target when actor may do action to it, and
// ErrForbidden when not. A lookup that fails is ErrUnavailable. The permission
// the action needs is checked apart, in the project the actor acts in.
//
// A caller names the project it acts in. The management secret may also name
// another project of that project's organization, and an organization-wide key
// another project of its organization. A caller bound to an environment names
// no other project.
func (p ProjectPaths) Scope(ctx context.Context, actor Actor, action ProjectAction, target string) (store.ProjectScope, error) {
	if err := p.admit(ctx, actor, action, target); err != nil {
		return store.ProjectScope{}, err
	}
	scope, err := store.NewProjectScope(target)
	if err != nil {
		return store.ProjectScope{}, denyCause(ErrForbidden, "project_id is required", err)
	}
	return scope, nil
}

func (p ProjectPaths) admit(ctx context.Context, actor Actor, action ProjectAction, target string) error {
	rule, known := projectRules[action]
	switch {
	case !known || target == "":
		return deniedProject()
	case rule.secretOnly && actor.Kind != KindInternal:
		return deny(ErrForbidden, "this action requires the internal secret")
	case rule.projectWide && actor.EnvironmentID != "":
		return deny(ErrForbidden, "this action requires a project-wide key")
	}

	switch actor.Kind {
	case KindInternal:
		return p.admitSecret(ctx, actor, rule, target)
	case KindAPIKey, KindUser, KindMachine:
		return p.admitTenant(ctx, actor, rule, target)
	default:
		return deniedProject()
	}
}

// admitSecret admits the internal secret, which reaches the organization of the
// project it names.
func (p ProjectPaths) admitSecret(ctx context.Context, actor Actor, rule projectRule, target string) error {
	if actor.ProjectID == "" {
		if !rule.secretNeedsNoProject {
			return deniedProject()
		}
		return nil
	}
	if actor.ProjectID == target && rule.secretOnly {
		return nil
	}
	_, err := p.sameOrganization(ctx, actor.ProjectID, target)
	return err
}

// admitTenant admits a key, a person or a machine: to their own project, and an
// organization key to a sibling project when the action allows it.
func (p ProjectPaths) admitTenant(ctx context.Context, actor Actor, rule projectRule, target string) error {
	if actor.ProjectID == "" {
		return deniedProject()
	}
	if actor.ProjectID == target {
		if !rule.liveProject {
			return nil
		}
		_, err := p.sameOrganization(ctx, target, target)
		return err
	}
	if !rule.organizationKeys || actor.Kind != KindAPIKey || actor.OrgID == "" || actor.EnvironmentID != "" {
		return deniedProject()
	}
	organization, err := p.sameOrganization(ctx, actor.ProjectID, target)
	if err != nil {
		return err
	}
	if organization != actor.OrgID {
		return deniedProject()
	}
	return nil
}

// sameOrganization returns the organization two projects share. A project that
// is gone or belongs to none shares nothing.
func (p ProjectPaths) sameOrganization(ctx context.Context, caller, target string) (string, error) {
	callerOrg, err := p.organizationOf(ctx, caller)
	if err != nil {
		return "", err
	}
	targetOrg := callerOrg
	if target != caller {
		if targetOrg, err = p.organizationOf(ctx, target); err != nil {
			return "", err
		}
	}
	if callerOrg == "" || callerOrg != targetOrg {
		return "", deniedProject()
	}
	return callerOrg, nil
}

func (p ProjectPaths) organizationOf(ctx context.Context, projectID string) (string, error) {
	scope, err := store.NewProjectScope(projectID)
	if err != nil {
		return "", denyCause(ErrForbidden, "access denied", err)
	}
	project, err := p.Store.GetProject(ctx, scope)
	switch {
	case errors.Is(err, store.ErrProjectNotFound):
		return "", deniedProject()
	case err != nil:
		return "", denyCause(ErrUnavailable, "failed to check project access", fmt.Errorf("get project %s: %w", projectID, err))
	case project == nil:
		return "", deniedProject()
	}
	return project.OrgID, nil
}

func deniedProject() error {
	return deny(ErrForbidden, "access denied")
}
