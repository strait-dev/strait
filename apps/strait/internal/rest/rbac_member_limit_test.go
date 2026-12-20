package rest

import (
	"context"
	"errors"
	"net/http"
	"sync/atomic"
	"testing"

	"github.com/danielgtaylor/huma/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/usage"
)

func memberRoleFixture() *domain.ProjectMemberRole {
	return &domain.ProjectMemberRole{
		ProjectID: "proj-1",
		UserID:    "user-1",
		RoleID:    "role-1",
	}
}

// newMemberAssignServer builds a server whose store holds no member yet (or the
// existing one) and counts assignments.
func newMemberAssignServer(limit ResourceLimit, existing *domain.ProjectMemberRole, assignCalls *atomic.Int64) *Server {
	return &Server{
		resourceLimit: limit,
		store: &APIStoreMock{
			GetMemberRoleFunc: func(context.Context, string, string) (*domain.ProjectMemberRole, error) {
				return existing, nil
			},
			AssignMemberRoleFunc: func(context.Context, *domain.ProjectMemberRole) error {
				assignCalls.Add(1)
				return nil
			},
		},
	}
}

func TestAssignMemberRoleWithLimit(t *testing.T) {
	t.Parallel()

	t.Run("PROJ-042 a nil limit allows the assignment", func(t *testing.T) {
		t.Parallel()
		var assignCalls atomic.Int64
		srv := newMemberAssignServer(nil, nil, &assignCalls)

		require.NoError(t, srv.assignMemberRoleWithLimit(context.Background(), memberRoleFixture()))
		require.EqualValues(t, 1, assignCalls.Load())
	})

	t.Run("PROJ-042 a new member is admitted against the members limit, then assigned", func(t *testing.T) {
		t.Parallel()
		var assignCalls atomic.Int64
		limit := &fakeResourceLimit{}
		srv := newMemberAssignServer(limit, nil, &assignCalls)

		require.NoError(t, srv.assignMemberRoleWithLimit(context.Background(), memberRoleFixture()))
		require.Equal(t, []usage.LimitKey{usage.LimitMembers}, limit.keys)
		require.EqualValues(t, 1, assignCalls.Load())
	})

	t.Run("PROJ-042 a member at the limit is refused and nothing is assigned", func(t *testing.T) {
		t.Parallel()
		var assignCalls atomic.Int64
		limit := &fakeResourceLimit{err: &usage.OverLimitError{ProjectID: "proj-1", Kind: string(usage.LimitMembers), Limit: 2, Used: 2}}
		srv := newMemberAssignServer(limit, nil, &assignCalls)

		err := srv.assignMemberRoleWithLimit(context.Background(), memberRoleFixture())
		var statusErr huma.StatusError
		require.ErrorAs(t, err, &statusErr)
		require.Equal(t, http.StatusTooManyRequests, statusErr.GetStatus())
		require.EqualValues(t, 0, assignCalls.Load())
	})

	t.Run("PROJ-042 a failing limit lookup refuses the assignment and hides the cause", func(t *testing.T) {
		t.Parallel()
		var assignCalls atomic.Int64
		limit := &fakeResourceLimit{err: &usage.DegradedError{Op: "count", Err: errors.New("limit store down")}}
		srv := newMemberAssignServer(limit, nil, &assignCalls)

		err := srv.assignMemberRoleWithLimit(context.Background(), memberRoleFixture())
		var statusErr huma.StatusError
		require.ErrorAs(t, err, &statusErr)
		require.Equal(t, http.StatusServiceUnavailable, statusErr.GetStatus())
		require.NotContains(t, err.Error(), "limit store down")
		require.EqualValues(t, 0, assignCalls.Load())
	})

	t.Run("PROJ-042 a failing member lookup refuses the assignment instead of skipping the limit", func(t *testing.T) {
		t.Parallel()
		var assignCalls atomic.Int64
		limit := &fakeResourceLimit{}
		srv := &Server{
			resourceLimit: limit,
			store: &APIStoreMock{
				GetMemberRoleFunc: func(context.Context, string, string) (*domain.ProjectMemberRole, error) {
					return nil, errors.New("connection reset")
				},
				AssignMemberRoleFunc: func(context.Context, *domain.ProjectMemberRole) error {
					assignCalls.Add(1)
					return nil
				},
			},
		}

		err := srv.assignMemberRoleWithLimit(context.Background(), memberRoleFixture())
		var statusErr huma.StatusError
		require.ErrorAs(t, err, &statusErr)
		require.Equal(t, http.StatusInternalServerError, statusErr.GetStatus())
		assert.NotContains(t, err.Error(), "connection reset")
		assert.Empty(t, limit.keys, "the limit is not skipped silently: the call fails before it")
		assert.EqualValues(t, 0, assignCalls.Load())
	})

	t.Run("PROJ-042 reassigning an existing member takes no new slot even at the limit", func(t *testing.T) {
		t.Parallel()
		var assignCalls atomic.Int64
		limit := &fakeResourceLimit{err: &usage.OverLimitError{ProjectID: "proj-1", Kind: string(usage.LimitMembers), Limit: 2, Used: 2}}
		existing := memberRoleFixture()
		srv := newMemberAssignServer(limit, existing, &assignCalls)

		require.NoError(t, srv.assignMemberRoleWithLimit(context.Background(), memberRoleFixture()))
		assert.Empty(t, limit.keys)
		assert.EqualValues(t, 1, assignCalls.Load())
	})
}
