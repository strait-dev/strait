package api

import (
	"context"
	"errors"
	"net/http"
	"sync/atomic"
	"testing"

	"strait/internal/domain"

	"github.com/danielgtaylor/huma/v2"
	"github.com/stretchr/testify/require"
)

func memberRoleFixture() *domain.ProjectMemberRole {
	return &domain.ProjectMemberRole{
		ProjectID: "proj-1",
		UserID:    "user-1",
		RoleID:    "role-1",
	}
}

type recordingMemberLimit struct {
	projects []string
	err      error
}

func (r *recordingMemberLimit) CheckMemberAssign(_ context.Context, projectID string) error {
	r.projects = append(r.projects, projectID)
	return r.err
}

func newMemberAssignServer(limit MemberAssignLimit, assignCalls *atomic.Int64) *Server {
	return &Server{
		memberLimit: limit,
		store: &APIStoreMock{
			AssignMemberRoleFunc: func(context.Context, *domain.ProjectMemberRole) error {
				assignCalls.Add(1)
				return nil
			},
		},
	}
}

func TestAssignMemberRoleWithLimit_NilLimitAllows(t *testing.T) {
	t.Parallel()

	var assignCalls atomic.Int64
	srv := newMemberAssignServer(nil, &assignCalls)

	require.NoError(t, srv.assignMemberRoleWithLimit(context.Background(), memberRoleFixture()))
	require.EqualValues(t, 1, assignCalls.Load())
}

func TestAssignMemberRoleWithLimit_AllowedLimitAssigns(t *testing.T) {
	t.Parallel()

	var assignCalls atomic.Int64
	limit := &recordingMemberLimit{}
	srv := newMemberAssignServer(limit, &assignCalls)

	require.NoError(t, srv.assignMemberRoleWithLimit(context.Background(), memberRoleFixture()))
	require.Equal(t, []string{"proj-1"}, limit.projects)
	require.EqualValues(t, 1, assignCalls.Load())
}

func TestAssignMemberRoleWithLimit_RejectionBlocksAssign(t *testing.T) {
	t.Parallel()

	var assignCalls atomic.Int64
	srv := newMemberAssignServer(&recordingMemberLimit{err: huma.Error402PaymentRequired("member limit reached")}, &assignCalls)

	err := srv.assignMemberRoleWithLimit(context.Background(), memberRoleFixture())
	var statusErr huma.StatusError
	require.ErrorAs(t, err, &statusErr)
	require.Equal(t, http.StatusPaymentRequired, statusErr.GetStatus())
	require.EqualValues(t, 0, assignCalls.Load())
}

func TestAssignMemberRoleWithLimit_SeamFailureFailsClosed(t *testing.T) {
	t.Parallel()

	var assignCalls atomic.Int64
	srv := newMemberAssignServer(&recordingMemberLimit{err: errors.New("limit store down")}, &assignCalls)

	err := srv.assignMemberRoleWithLimit(context.Background(), memberRoleFixture())
	var statusErr huma.StatusError
	require.ErrorAs(t, err, &statusErr)
	require.Equal(t, http.StatusInternalServerError, statusErr.GetStatus())
	require.NotContains(t, err.Error(), "limit store down")
	require.EqualValues(t, 0, assignCalls.Load())
}
