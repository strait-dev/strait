package access_test

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"

	"strait/internal/access"
	"strait/internal/store"
)

// adminLists answers each read of the admins with the next list.
type adminLists struct {
	lists [][]string
	err   error
}

func (a *adminLists) LockProjectAdmins(context.Context, store.ProjectScope) ([]string, error) {
	if len(a.lists) == 0 {
		return nil, a.err
	}
	next := a.lists[0]
	a.lists = a.lists[1:]
	return next, nil
}

func TestKeepAdmins(t *testing.T) {
	t.Parallel()
	scope, err := store.NewProjectScope(testProject)
	require.NoError(t, err)
	down := errors.New("database down")

	for _, tt := range []struct {
		name   string
		lists  [][]string
		change error
		want   error
	}{
		{name: "the same admins", lists: [][]string{{"a", "b"}, {"b", "a"}}},
		{name: "one more admin", lists: [][]string{{"a"}, {"a", "b"}}},
		{name: "one admin fewer", lists: [][]string{{"a", "b"}, {"a"}}, want: access.ErrAdminOnly},
		{name: "another admin in their place", lists: [][]string{{"a"}, {"b"}}, want: access.ErrAdminOnly},
		{name: "the last admin", lists: [][]string{{"a"}}, change: access.ErrLastAdmin, want: access.ErrAdminOnly},
		{name: "a change that fails", lists: [][]string{{"a"}}, change: down, want: down},
		{name: "the first read fails", want: down},
		{name: "the second read fails", lists: [][]string{{"a"}}, want: down},
	} {
		t.Run("ACC-261 "+tt.name, func(t *testing.T) {
			t.Parallel()
			admins := &adminLists{lists: tt.lists, err: down}
			err := access.KeepAdmins(t.Context(), admins, scope, func(context.Context) error { return tt.change })
			if tt.want == nil {
				require.NoError(t, err)
				return
			}
			require.ErrorIs(t, err, tt.want)
		})
	}
}
