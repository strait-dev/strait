package access

import (
	"context"
	"errors"

	"github.com/samber/lo"

	"strait/internal/domain"
	"strait/internal/store"
)

// ErrAdminOnly refuses a caller who is not an admin a change that ends a member's admin right.
var ErrAdminOnly = errors.New("access: only an admin can remove an admin")

// AdminOnlyReason is the message ErrAdminOnly shows the caller.
const AdminOnlyReason = "only an admin can remove an admin"

// AdminStore lists the admins of a project and holds them still until the transaction ends.
type AdminStore interface {
	LockProjectAdmins(ctx context.Context, scope store.ProjectScope) ([]string, error)
}

var _ AdminStore = (*store.Queries)(nil)

// IsAdmin reports whether a caller acts with every permission of the project. held is as in CanGrant.
func IsAdmin(actor Actor, held []string) bool {
	return CanGrant(actor, held, []string{domain.PermissionAll}) == nil
}

// KeepAdmins runs a change made by a caller who is not an admin, and returns ErrAdminOnly when a
// member was an admin before it and is not one after it. Run it in a transaction and roll that back
// on an error.
func KeepAdmins(ctx context.Context, admins AdminStore, scope store.ProjectScope, change func(context.Context) error) error {
	before, err := admins.LockProjectAdmins(ctx, scope)
	if err != nil {
		return err
	}
	if err := change(ctx); err != nil {
		if errors.Is(err, ErrLastAdmin) {
			return ErrAdminOnly
		}
		return err
	}
	after, err := admins.LockProjectAdmins(ctx, scope)
	if err != nil {
		return err
	}
	if !lo.Every(after, before) {
		return ErrAdminOnly
	}
	return nil
}
