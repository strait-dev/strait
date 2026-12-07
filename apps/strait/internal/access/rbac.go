package access

import (
	"context"
	"errors"
	"fmt"

	"strait/internal/domain"
	"strait/internal/store"
)

// ErrLastAdmin refuses removing or demoting a project's only admin.
var ErrLastAdmin = errors.New("access: a project keeps at least one admin")

// LastAdminReason is the message ErrLastAdmin shows the caller.
const LastAdminReason = "a project keeps at least one admin: give another member an admin role first"

// RoleStore changes project roles and assignments. Each change is refused with
// store.ErrLastAdmin when it would leave the project with no admin.
type RoleStore interface {
	AssignMemberRole(ctx context.Context, member *domain.ProjectMemberRole) error
	RemoveMemberRole(ctx context.Context, projectID, userID string) error
	UpdateProjectRole(ctx context.Context, scope store.ProjectScope, role *domain.ProjectRole) error
	DeleteProjectRole(ctx context.Context, scope store.ProjectScope, id string) error
}

var _ RoleStore = (*store.Queries)(nil)

// Roles changes who holds what in a project. Whether the caller may make the
// change is checked before it, with Authorize and CanGrant.
type Roles struct {
	Store RoleStore
}

// Assign gives a member a role, replacing the one they hold.
func (r Roles) Assign(ctx context.Context, member *domain.ProjectMemberRole) error {
	return RoleError(r.Store.AssignMemberRole(ctx, member))
}

// Remove ends a member's role in a project.
func (r Roles) Remove(ctx context.Context, projectID, userID string) error {
	return RoleError(r.Store.RemoveMemberRole(ctx, projectID, userID))
}

// Update changes a custom role.
func (r Roles) Update(ctx context.Context, scope store.ProjectScope, role *domain.ProjectRole) error {
	return RoleError(r.Store.UpdateProjectRole(ctx, scope, role))
}

// Delete removes a custom role and the assignments of it.
func (r Roles) Delete(ctx context.Context, scope store.ProjectScope, id string) error {
	return RoleError(r.Store.DeleteProjectRole(ctx, scope, id))
}

// RoleError adds ErrLastAdmin to a store error that means it.
func RoleError(err error) error {
	if errors.Is(err, store.ErrLastAdmin) {
		return fmt.Errorf("%w: %w", ErrLastAdmin, err)
	}
	return err
}
