package access

import (
	"context"
	"errors"

	"strait/internal/domain"
	"strait/internal/store"
)

// OrgStore reads organizations and who belongs to them.
type OrgStore interface {
	ResolveOrgScope(ctx context.Context, orgID string) (store.OrgScope, error)
	GetOrgMembership(ctx context.Context, scope store.ProjectScope, userID string) (domain.OrgMembership, error)
	GetOrgRole(ctx context.Context, org store.OrgScope, userID string) (domain.OrgRole, error)
}

var _ OrgStore = (*store.Queries)(nil)

// Organizations answers what depends on an organization: the scope of its
// projects, and what its owners and admins may do. An organization role opens
// no project on its own.
type Organizations struct {
	Store OrgStore
}

// Scope is the store scope of every project of an organization. This is the
// only place one is built. The caller has already been admitted to orgID.
func (o Organizations) Scope(ctx context.Context, orgID string) (store.OrgScope, error) {
	scope, err := o.Store.ResolveOrgScope(ctx, orgID)
	if err != nil {
		return store.OrgScope{}, denyCause(ErrUnavailable, "failed to resolve organization", err)
	}
	return scope, nil
}

// CanReadOrg admits a read across every project of an organization: an
// organization-wide key of it that is bound to no environment, or the
// management secret. People and machines read one project at a time.
func CanReadOrg(actor Actor, orgID string) error {
	switch {
	case actor.Kind == KindInternal:
		return nil
	case actor.Kind != KindAPIKey || actor.OrgID == "":
		return deny(ErrForbidden, "org-scoped api key required for cross-project queries")
	case actor.OrgID != orgID:
		return deny(ErrForbidden, "api key does not belong to this organization")
	case actor.EnvironmentID != "":
		return deny(ErrForbidden, "reading across an organization requires a project-wide key")
	}
	return nil
}

const notOrgManagerReason = "only an owner or admin of the organization may do this"

// CanManage admits an action on what belongs to an organization as a whole,
// such as its keys: the management secret acting for itself, a key of the
// organization that is bound to no environment, or a person who is an owner or
// admin of it. permission is what the action needs. A key holds it, and a token
// limited by scopes names it.
func (o Organizations) CanManage(ctx context.Context, actor Actor, orgID, permission string) error {
	if decided, err := manageByCredential(actor, orgID, permission); decided {
		return err
	}
	scope, err := o.Scope(ctx, orgID)
	if err != nil {
		return err
	}
	role, err := o.Store.GetOrgRole(ctx, scope, actor.ID)
	if err != nil {
		return denyCause(ErrUnavailable, "failed to check organization membership", err)
	}
	if !role.ManagesOrg() {
		return deny(ErrForbidden, notOrgManagerReason)
	}
	return nil
}

// manageByCredential answers what the credential alone decides. A person whose
// token allows the permission is left to their role in the organization.
func manageByCredential(actor Actor, orgID, permission string) (decided bool, err error) {
	switch {
	case orgID == "":
		return true, deny(ErrForbidden, notOrgManagerReason)
	case actor.Kind == KindInternal && actor.ID == "":
		return true, nil
	case actor.Kind == KindAPIKey:
		if actor.OrgID != orgID || actor.EnvironmentID != "" || !domain.HasScope(actor.Scopes, permission) {
			return true, deny(ErrForbidden, notOrgManagerReason)
		}
		return true, nil
	case !isPerson(actor):
		return true, deny(ErrForbidden, notOrgManagerReason)
	case actor.Ceiling != nil && !domain.HasScope(actor.Ceiling, permission):
		return true, deny(ErrForbidden, "token scopes do not include "+permission)
	}
	return false, nil
}

// IsMember reports whether a person belongs to the organization, in any role.
func (o Organizations) IsMember(ctx context.Context, actor Actor, orgID string) (bool, error) {
	scope, err := o.Scope(ctx, orgID)
	if err != nil {
		return false, err
	}
	role, err := o.Store.GetOrgRole(ctx, scope, actor.ID)
	if err != nil {
		return false, denyCause(ErrUnavailable, "failed to check organization membership", err)
	}
	return role != "", nil
}

// CanCreateKey admits a new secret for a key that reaches every project of
// orgID: the management secret acting for itself, or an owner or admin of the
// organization. orgID must be the organization of the key's project.
func (o Organizations) CanCreateKey(ctx context.Context, actor Actor, projectID, orgID string) error {
	membership, err := o.membership(ctx, projectID, actor.ID)
	if err != nil {
		return err
	}
	if membership.OrgID == "" || membership.OrgID != orgID {
		return deny(ErrForbidden, "org_id is not the organization of the project")
	}
	if actor.Kind == KindInternal && actor.ID == "" {
		return nil
	}
	if !isPerson(actor) || !membership.Role.ManagesOrg() {
		return deny(ErrForbidden, "only an owner or admin of the organization manages organization keys")
	}
	return nil
}

// CanSelfGrant admits a person who gives themselves a project role: only an
// owner of the project's organization, whether or not they hold a role there.
// A token limited by scopes needs rbac:manage among them.
func (o Organizations) CanSelfGrant(ctx context.Context, actor Actor, projectID string) error {
	if !isPerson(actor) {
		return deny(ErrForbidden, "only a signed-in person grants themselves a role")
	}
	if actor.Ceiling != nil && !domain.HasScope(actor.Ceiling, domain.PermissionRBACManage) {
		return deny(ErrForbidden, "token scopes do not include "+domain.PermissionRBACManage)
	}
	membership, err := o.membership(ctx, projectID, actor.ID)
	if err != nil {
		return err
	}
	if membership.Role != domain.OrgRoleOwner {
		return deny(ErrForbidden, "only an owner of the organization grants themselves a role")
	}
	return nil
}

// CanDeleteProject admits a person who deletes the project they act in and hold
// no role in: only an owner of its organization. A token limited by scopes
// needs projects:manage among them.
func (o Organizations) CanDeleteProject(ctx context.Context, actor Actor) error {
	if actor.Kind != KindUser || actor.ID == "" {
		return deny(ErrForbidden, "only a signed-in person deletes a project without a role in it")
	}
	if actor.Ceiling != nil && !domain.HasScope(actor.Ceiling, domain.PermissionProjectsManage) {
		return deny(ErrForbidden, "token scopes do not include "+domain.PermissionProjectsManage)
	}
	membership, err := o.membership(ctx, actor.ProjectID, actor.ID)
	if err != nil {
		return err
	}
	if membership.Role != domain.OrgRoleOwner {
		return deny(ErrForbidden, "only an owner of the organization deletes a project without a role in it")
	}
	return nil
}

func (o Organizations) membership(ctx context.Context, projectID, userID string) (domain.OrgMembership, error) {
	scope, err := store.NewProjectScope(projectID)
	if err != nil {
		return domain.OrgMembership{}, denyCause(ErrForbidden, "project context is required", err)
	}
	membership, err := o.Store.GetOrgMembership(ctx, scope, userID)
	if errors.Is(err, store.ErrProjectNotFound) {
		return domain.OrgMembership{}, denyCause(ErrForbidden, "project not found", err)
	}
	if err != nil {
		return domain.OrgMembership{}, denyCause(ErrUnavailable, "failed to check organization membership", err)
	}
	return membership, nil
}

// isPerson reports a caller that stands for one human: a signed-in user, or the
// management secret acting for one.
func isPerson(actor Actor) bool {
	if actor.ID == "" {
		return false
	}
	return actor.Kind == KindUser || actor.Kind == KindInternal
}
