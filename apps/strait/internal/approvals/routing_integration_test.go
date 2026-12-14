//go:build integration

package approvals_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/approvals"
	"strait/internal/domain"
)

func TestRouting(t *testing.T) {
	t.Run("APPR-004 the route gives approvers, channels and time", func(t *testing.T) {
		w := newWorld(t)
		channel := w.channel(t, "")
		route := w.route(t, func(r *approvals.Route) {
			r.ChannelIDs, r.EscalateTo, r.EscalateAfter = []string{channel}, []string{"cy"}, 30*time.Minute
		})
		a := w.action(t)

		assert.Equal(t, route.ID, a.RouteID)
		assert.Equal(t, route.Approvers, a.Approvers)
		assert.Equal(t, []string{channel}, a.ChannelIDs)
		require.NotNil(t, a.ExpiresAt)
		require.NotNil(t, a.EscalateAt)
		assert.Equal(t, time.Hour, a.ExpiresAt.Sub(a.RequestedAt))
		assert.Equal(t, 30*time.Minute, a.EscalateAt.Sub(a.RequestedAt))
		assert.Equal(t, []string{"approval_escalation", "approval_expiry"},
			list(t, `SELECT kind FROM timers WHERE subject_id = $1 ORDER BY kind`, a.ID))
	})

	t.Run("APPR-007 the most specific route wins and there is one approval", func(t *testing.T) {
		w := newWorld(t)
		tool, env := newID(), newID()
		w.route(t, func(r *approvals.Route) { r.Priority = 10 })
		w.route(t, func(r *approvals.Route) { r.RiskTier, r.Tag, r.Priority = "", "money", 99 })
		w.route(t, func(r *approvals.Route) { r.RiskTier, r.ToolID, r.EnvironmentID, r.Priority = "", tool, newID(), 99 })
		gone := w.route(t, func(r *approvals.Route) { r.RiskTier, r.ToolID, r.Priority = "", tool, 99 })
		require.NoError(t, approvals.ArchiveRoute(w.ctx(t), w.q, w.scope, gone.ID))
		want := w.route(t, func(r *approvals.Route) { r.RiskTier, r.ToolID, r.EnvironmentID = "", tool, env })

		run := w.run(t)
		a, err := w.requestAction(t.Context(), approvals.ActionRequest{
			ActionID: newID(), RunID: run,
			Subject: approvals.Subject{EnvironmentID: env, ToolID: tool, RiskTier: "critical", Tags: []string{"money"}},
		})
		require.NoError(t, err)
		assert.Equal(t, want.ID, a.RouteID)
		assert.Equal(t, 1, scan[int](t, `SELECT count(*) FROM approvals WHERE run_id = $1`, run))
	})

	t.Run("APPR-005 with no route the admins answer", func(t *testing.T) {
		w := newWorld(t)
		a := w.action(t)
		assert.Empty(t, a.RouteID)
		require.NotNil(t, a.ExpiresAt)

		_, err := w.s.Decide(t.Context(), w.scope, w.user("ana"), approve(a))
		require.ErrorIs(t, err, approvals.ErrNotApprover)
		_, err = w.s.Decide(t.Context(), w.scope, w.user("root"), approve(a))
		require.NoError(t, err)
	})

	t.Run("APPR-006 a pipeline step with no approvers takes any member with the permission", func(t *testing.T) {
		w := newWorld(t)
		a := w.step(t, nil)
		_, err := w.s.Decide(t.Context(), w.scope, w.user("viewer"), approve(a))
		require.Error(t, err)
		_, err = w.s.Decide(t.Context(), w.scope, w.user("cy"), approve(a))
		require.NoError(t, err)
	})

	t.Run("APPR-006 a role names the members that hold it now", func(t *testing.T) {
		w := newWorld(t)
		role := w.join(t, "cy", domain.ScopePipelinesWrite)
		w.route(t, func(r *approvals.Route) { r.Approvers = []string{"role:" + role} })
		a, b := w.action(t), w.action(t)

		_, err := w.s.Decide(t.Context(), w.scope, w.user("ana"), approve(a))
		require.ErrorIs(t, err, approvals.ErrNotApprover)
		_, err = w.s.Decide(t.Context(), w.scope, w.user("cy"), approve(a))
		require.NoError(t, err)

		w.join(t, "cy", domain.ScopePipelinesWrite)
		_, err = w.s.Decide(t.Context(), w.scope, w.user("cy"), approve(b))
		require.ErrorIs(t, err, approvals.ErrNotApprover)
	})

	t.Run("APPR-008 an approval keeps its approvers and time, and a removed approver is out at once", func(t *testing.T) {
		w := newWorld(t)
		route := w.route(t, nil)
		a := w.action(t)
		edited := *route
		edited.Approvers, edited.Timeout = []string{"bo", "cy"}, 24*time.Hour
		_, err := approvals.SaveRoute(w.ctx(t), w.q, w.scope, edited)
		require.NoError(t, err)

		assert.True(t, scan[bool](t, `SELECT expires_at = $2 AND approvers = '{ana,bo}' FROM approvals WHERE id = $1`, a.ID, a.ExpiresAt))
		_, err = w.s.Decide(t.Context(), w.scope, w.user("ana"), approve(a))
		require.ErrorIs(t, err, approvals.ErrNotApprover, "ana was removed")
		_, err = w.s.Decide(t.Context(), w.scope, w.user("cy"), approve(a))
		require.ErrorIs(t, err, approvals.ErrNotApprover, "cy was added after the request")
		for person, want := range map[string]int{"ana": 0, "bo": 1, "cy": 0} {
			waiting, err := w.s.Inbox(t.Context(), w.scope, w.user(person), 0, "")
			require.NoError(t, err)
			assert.Len(t, waiting, want, person)
		}

		require.NoError(t, approvals.ArchiveRoute(w.ctx(t), w.q, w.scope, route.ID))
		_, err = w.s.Decide(t.Context(), w.scope, w.user("bo"), approve(a))
		require.NoError(t, err, "an archived route keeps its approvals")
	})

	t.Run("APPR-004 a route of another project cannot be changed", func(t *testing.T) {
		w, other := newWorld(t), newWorld(t)
		route := w.route(t, nil)
		_, err := approvals.SaveRoute(other.ctx(t), other.q, other.scope, *route)
		require.ErrorIs(t, err, approvals.ErrRouteNotFound)
		require.ErrorIs(t, approvals.ArchiveRoute(other.ctx(t), other.q, other.scope, route.ID), approvals.ErrRouteNotFound)
		listed, err := other.q.ListApprovalRoutes(other.ctx(t), other.scope, 10, "")
		require.NoError(t, err)
		assert.Empty(t, listed)
		listed, err = w.q.ListApprovalRoutes(w.ctx(t), w.scope, 10, "")
		require.NoError(t, err)
		assert.Len(t, listed, 1)
	})
}
