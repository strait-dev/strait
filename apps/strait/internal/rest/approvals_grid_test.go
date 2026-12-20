package rest

import (
	"context"

	"strait/internal/access"
	"strait/internal/approvals"
	"strait/internal/store"
)

// gridApprovals stands in for the approvals module in the route grid. It has no
// approval and no route, so a call that names one is recorded as the read that
// finds nothing.
type gridApprovals struct{ gridServices }

var _ ApprovalService = gridApprovals{}

func (g gridApprovals) Get(_ context.Context, scope store.TenantScope, _ access.Actor, _ string) (*approvals.View, error) {
	g.record("GetApproval", scope.ProjectID())
	return nil, approvals.ErrApprovalNotFound
}

func (g gridApprovals) OfStep(_ context.Context, scope store.TenantScope, _, _ string) (string, error) {
	g.record("GetApprovalOfStep", scope.ProjectID())
	return "", approvals.ErrApprovalNotFound
}

func (g gridApprovals) List(_ context.Context, scope store.TenantScope, _ access.Actor, _ approvals.Filter) ([]approvals.View, error) {
	g.record("ListApprovals", scope.ProjectID())
	return nil, nil
}

func (g gridApprovals) Decide(_ context.Context, scope store.TenantScope, _ access.Actor, _ approvals.Answer) (*approvals.Decided, error) {
	g.record("GetApproval", scope.ProjectID())
	return nil, approvals.ErrApprovalNotFound
}

func (g gridApprovals) Routes(_ context.Context, scope store.ProjectScope, _ int, _ string) ([]approvals.Route, error) {
	g.record("ListApprovalRoutes", scope.ProjectID())
	return nil, nil
}

func (g gridApprovals) Route(_ context.Context, scope store.ProjectScope, _ string) (*approvals.Route, error) {
	g.record("GetApprovalRoute", scope.ProjectID())
	return nil, approvals.ErrRouteNotFound
}

func (g gridApprovals) SaveRoute(_ context.Context, scope store.ProjectScope, r approvals.Route) (*approvals.Route, error) {
	if r.ID != "" {
		g.record("GetApprovalRoute", scope.ProjectID())
		return nil, approvals.ErrRouteNotFound
	}
	g.record("SaveApprovalRoute", scope.ProjectID())
	return &r, nil
}

func (g gridApprovals) ArchiveRoute(_ context.Context, scope store.ProjectScope, _ string) error {
	g.record("GetApprovalRoute", scope.ProjectID())
	return approvals.ErrRouteNotFound
}

func (g gridApprovals) Settings(_ context.Context, scope store.ProjectScope) (approvals.Settings, error) {
	g.record("GetApprovalSettings", scope.ProjectID())
	return approvals.Settings{}, nil
}

func (g gridApprovals) SaveSettings(_ context.Context, scope store.ProjectScope, _ approvals.Settings) error {
	g.record("SaveApprovalSettings", scope.ProjectID())
	return nil
}
