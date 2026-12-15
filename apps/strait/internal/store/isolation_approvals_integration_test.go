//go:build integration

package store_test

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"strait/internal/store"
)

func isolationApprovalRoute(t *testing.T, ctx context.Context, q *store.Queries, owner store.ProjectScope) isolationRow {
	t.Helper()
	route, err := q.SaveApprovalRoute(ctx, owner, store.ApprovalRoute{
		Name: "isolated", RiskTier: "write", Approvers: []string{"u"}, Timeout: time.Minute, TimeoutOutcome: "reject",
	})
	require.NoError(t, err)
	holds := func(routes []store.ApprovalRoute, err error) (bool, error) {
		return slices.ContainsFunc(routes, func(r store.ApprovalRoute) bool { return r.ID == route.ID }), err
	}
	return isolationRow{
		get: func(ctx context.Context, scope store.ProjectScope) (bool, error) {
			return holds(q.ListMatchingApprovalRoutes(ctx, scope, store.ApprovalSubject{RiskTier: "write"}))
		},
		list: func(ctx context.Context, scope store.ProjectScope) (bool, error) {
			return holds(q.ListApprovalRoutes(ctx, scope, 10, ""))
		},
		update: func(ctx context.Context, scope store.ProjectScope) error {
			changed := *route
			changed.Name = "taken"
			_, err := q.SaveApprovalRoute(ctx, scope, changed)
			return isolationRefused(err, store.ErrApprovalRouteMissing)
		},
		remove: func(ctx context.Context, scope store.ProjectScope) error {
			return isolationRefused(q.ArchiveApprovalRoute(ctx, scope, route.ID), store.ErrApprovalRouteMissing)
		},
		where: `id = $1`,
		args:  []any{route.ID},
	}
}

func isolationApprovalSettings(t *testing.T, ctx context.Context, q *store.Queries, owner store.ProjectScope) isolationRow {
	t.Helper()
	require.NoError(t, q.SaveApprovalSettings(ctx, owner, store.ApprovalSettings{AllowSelfApproval: true}))
	return isolationRow{
		get: func(ctx context.Context, scope store.ProjectScope) (bool, error) {
			settings, err := q.GetApprovalSettings(ctx, scope)
			return settings.AllowSelfApproval, err
		},
		update: func(ctx context.Context, scope store.ProjectScope) error {
			return q.SaveApprovalSettings(ctx, scope, store.ApprovalSettings{ReasonCodes: []string{"taken"}})
		},
		where: `project_id = $1`,
		args:  []any{owner.ProjectID()},
	}
}

func approvalRow(t *testing.T, ctx context.Context, q *store.Queries, projectID, environmentID string) *store.Approval {
	t.Helper()
	approval, created, err := q.CreateApproval(ctx, scopedProject(projectID), store.ApprovalRequest{
		EnvironmentID: environmentID, RunID: newID(), StepRunID: newID(), Approvers: []string{"u"},
		ExpireAfter: time.Hour, TimeoutOutcome: "reject",
	})
	require.NoError(t, err)
	require.True(t, created)
	return approval
}

// approvalReads are the two ways a person reads an approval.
func approvalReads(q *store.Queries, approval *store.Approval) (get, list func(context.Context, store.TenantScope) (bool, error)) {
	get = func(ctx context.Context, scope store.TenantScope) (bool, error) {
		_, err := q.GetApprovalCase(ctx, scope, approval.ID, store.ApprovalVoter{ActorID: "u"})
		return isolationSeen(err, store.ErrApprovalMissing)
	}
	list = func(ctx context.Context, scope store.TenantScope) (bool, error) {
		listed, err := q.ListApprovals(ctx, scope, store.ApprovalVoter{ActorID: "u", Keys: []string{"u"}}, store.ApprovalFilter{Limit: 10})
		return slices.ContainsFunc(listed, func(a store.ApprovalCase) bool { return a.Approval.ID == approval.ID }), err
	}
	return get, list
}

func isolationApproval(t *testing.T, ctx context.Context, q *store.Queries, owner store.ProjectScope) isolationRow {
	t.Helper()
	approval := approvalRow(t, ctx, q, owner.ProjectID(), "")
	get, list := approvalReads(q, approval)
	return isolationRow{
		get:  func(ctx context.Context, scope store.ProjectScope) (bool, error) { return get(ctx, scope) },
		list: func(ctx context.Context, scope store.ProjectScope) (bool, error) { return list(ctx, scope) },
		update: func(ctx context.Context, scope store.ProjectScope) error {
			_, err := q.CancelApprovalsOfRuns(ctx, scope, []string{approval.RunID}, "taken")
			return err
		},
		where: `id = $1`,
		args:  []any{approval.ID},
	}
}

func environmentApproval(t *testing.T, ctx context.Context, q *store.Queries, projectID, environmentID string) environmentRow {
	t.Helper()
	approval := approvalRow(t, ctx, q, projectID, environmentID)
	get, list := approvalReads(q, approval)
	return environmentRow{
		get:   get,
		lists: []func(context.Context, store.TenantScope) (bool, error){list},
		where: `id = $1`, args: []any{approval.ID},
	}
}
