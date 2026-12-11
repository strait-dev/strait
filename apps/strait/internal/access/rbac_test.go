package access_test

import (
	"context"
	"errors"
	"testing"

	"strait/internal/access"
	"strait/internal/domain"
	"strait/internal/store"

	"github.com/stretchr/testify/require"
)

// refusingRoles answers every role change with one error.
type refusingRoles struct{ err error }

func (r refusingRoles) AssignMemberRole(context.Context, *domain.ProjectMemberRole) error {
	return r.err
}
func (r refusingRoles) RemoveMemberRole(context.Context, string, string) error { return r.err }
func (r refusingRoles) UpdateProjectRole(context.Context, store.ProjectScope, *domain.ProjectRole) error {
	return r.err
}

func (r refusingRoles) DeleteProjectRole(context.Context, store.ProjectScope, string) error {
	return r.err
}

func TestRoleChangesThatWouldRemoveTheLastAdmin(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	scope, err := store.NewProjectScope(testProject)
	require.NoError(t, err)

	changes := map[string]func(access.Roles) error{
		"demote":      func(r access.Roles) error { return r.Assign(ctx, &domain.ProjectMemberRole{}) },
		"remove":      func(r access.Roles) error { return r.Remove(ctx, testProject, "u1") },
		"edit role":   func(r access.Roles) error { return r.Update(ctx, scope, &domain.ProjectRole{}) },
		"delete role": func(r access.Roles) error { return r.Delete(ctx, scope, "role-1") },
	}
	for name, change := range changes {
		t.Run("ACC-121 "+name+" is refused with a typed error", func(t *testing.T) {
			t.Parallel()
			err := change(access.Roles{Store: refusingRoles{err: store.ErrLastAdmin}})
			require.ErrorIs(t, err, access.ErrLastAdmin)

			other := errors.New("database down")
			err = change(access.Roles{Store: refusingRoles{err: other}})
			require.ErrorIs(t, err, other)
			require.NotErrorIs(t, err, access.ErrLastAdmin)
		})
	}
}
