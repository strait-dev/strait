package access

import (
	"context"
	"slices"

	"strait/internal/domain"
)

// Resource names the one object a request targets, for resource and tag
// policies. The zero value names none.
type Resource struct {
	Type string
	ID   string
}

// Request is one permission check.
type Request struct {
	Permission string
	// ProjectID is the project the request acts in.
	ProjectID string
	Resource  Resource
}

// Permissions reads what a person was granted in a project.
type Permissions interface {
	// RolePermissions returns the permissions of the user's role, including
	// inherited ones, or nil when the user holds no role.
	RolePermissions(ctx context.Context, projectID, userID string) ([]string, error)
	// PolicyAllows reports whether a resource or tag policy grants the user the
	// permission on the resource.
	PolicyAllows(ctx context.Context, projectID, userID, permission string, resource Resource) bool
}

// Authorize reports whether actor may use req.Permission in req.ProjectID.
//
// An actor reaches only its own project; the management secret is the one
// exception. A person needs a role or a policy in the project: no organization
// role grants access by itself.
func Authorize(ctx context.Context, perms Permissions, actor Actor, req Request) error {
	if actor.Kind == KindInternal {
		return nil
	}
	if req.ProjectID != actor.ProjectID {
		return deny(ErrForbidden, "resource does not belong to the authenticated project")
	}
	switch actor.Kind {
	case KindAPIKey, KindMachine, KindSSEToken, KindRunToken:
		if domain.HasScope(actor.Scopes, req.Permission) {
			return nil
		}
		return missingPermission(req.Permission)
	case KindUser:
		return authorizeUser(ctx, perms, actor, req)
	default:
		return deny(ErrForbidden, "unknown actor type")
	}
}

func authorizeUser(ctx context.Context, perms Permissions, actor Actor, req Request) error {
	if req.ProjectID == "" || actor.ID == "" {
		return deny(ErrForbidden, "missing project or actor context")
	}
	if actor.Ceiling != nil && !domain.HasScope(actor.Ceiling, req.Permission) {
		return missingPermission(req.Permission)
	}
	granted, err := perms.RolePermissions(ctx, req.ProjectID, actor.ID)
	if err != nil {
		return denyCause(ErrUnavailable, "failed to load permissions", err)
	}
	if granted == nil {
		return deny(ErrForbidden, "no role assigned in this project")
	}
	if domain.HasScope(granted, req.Permission) {
		return nil
	}
	if req.Resource.Type != "" && req.Resource.ID != "" &&
		perms.PolicyAllows(ctx, req.ProjectID, actor.ID, req.Permission, req.Resource) {
		return nil
	}
	return missingPermission(req.Permission)
}

func missingPermission(permission string) error {
	return deny(ErrForbidden, "insufficient permissions: requires "+permission)
}

// CanGrant reports whether a caller may give someone else the requested
// permissions, in a role, a key, a policy, or a claim mapping. Nobody grants
// more than they hold, and a caller that holds nothing grants nothing. held is
// the caller's own effective permissions; the management secret is not limited.
func CanGrant(actor Actor, held, requested []string) error {
	if actor.Kind == KindInternal {
		return nil
	}
	ceiling := actor.Ceiling
	if slices.Contains(held, domain.PermissionAll) && ceiling == nil {
		return nil
	}
	for _, permission := range requested {
		if permission == domain.PermissionAll && !slices.Contains(held, domain.PermissionAll) {
			return deny(ErrForbidden, "cannot grant wildcard permission: caller does not have wildcard scope")
		}
		if !domain.HasScope(held, permission) || (ceiling != nil && !domain.HasScope(ceiling, permission)) {
			return deny(ErrForbidden, "cannot grant permission "+permission+": caller does not have it")
		}
	}
	return nil
}
