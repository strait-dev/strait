//go:build integration

package approvals_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/approvals"
	"strait/internal/store"
)

func TestTimeout(t *testing.T) {
	t.Run("APPR-037 APPR-039 an approval expires once", func(t *testing.T) {
		w := newWorld(t)
		channel := w.channel(t, "")
		w.route(t, func(r *approvals.Route) { r.ChannelIDs = []string{channel} })
		a := w.action(t)
		elapse(t, a.ID, time.Hour-time.Minute)
		require.NoError(t, w.fire(t.Context(), a.ID))
		require.Equal(t, approvals.StatePending, state(t, a), "a minute before")

		elapse(t, a.ID, time.Minute)
		require.NoError(t, w.fire(t.Context(), a.ID))
		require.NoError(t, w.fire(t.Context(), a.ID))
		assert.Equal(t, approvals.StateExpired, settled(t, a))
		assert.Equal(t, "system system timed_out", scan[string](t, `SELECT concat_ws(' ', actor_id, actor_type, data->>'reason_code')
			FROM record_entries WHERE subject_id = $1 AND action = 'approval.expired'`, a.ID))
		assert.Equal(t, []string{"approval.requested", "approval.expired"}, noticed(t, a))
	})

	t.Run("APPR-040 an answer after the time changes nothing", func(t *testing.T) {
		w := newWorld(t)
		w.route(t, nil)
		a := w.action(t)
		elapse(t, a.ID, time.Hour)
		_, err := w.s.Decide(t.Context(), w.scope, w.user("ana"), approve(a))
		require.ErrorIs(t, err, approvals.ErrExpired, "before the timer fired")
		assert.Equal(t, approvals.StatePending, state(t, a))
		waiting, err := w.inbox(t, "ana", 0, "")
		require.NoError(t, err)
		assert.Empty(t, waiting)

		require.NoError(t, w.fire(t.Context(), a.ID))
		_, err = w.s.Decide(t.Context(), w.scope, w.user("ana"), approve(a))
		require.ErrorIs(t, err, approvals.ErrExpired, "after the timer fired")
		assert.Equal(t, approvals.StateExpired, settled(t, a))
	})

	t.Run("APPR-041 APPR-039 a late timer leaves an answered approval alone", func(t *testing.T) {
		w := newWorld(t)
		w.route(t, nil)
		a := w.action(t)
		_, err := w.s.Decide(t.Context(), w.scope, w.user("ana"), reject(a))
		require.NoError(t, err)
		elapse(t, a.ID, time.Hour)
		require.NoError(t, w.fire(t.Context(), a.ID))
		assert.Equal(t, approvals.StateRejected, settled(t, a))
	})

	t.Run("APPR-042 a cost gate approves itself and says so", func(t *testing.T) {
		w := newWorld(t)
		a := w.step(t, func(r *approvals.StepRequest) { r.Timeout, r.TimeoutOutcome = time.Hour, approvals.TimeoutApprove })
		elapse(t, a.ID, time.Hour)
		_, err := w.s.Decide(t.Context(), w.scope, w.user("ana"), reject(a))
		require.ErrorIs(t, err, approvals.ErrExpired, "how late the timer is decides nothing")
		require.NoError(t, w.fire(t.Context(), a.ID))
		assert.Equal(t, approvals.StateApproved, state(t, a))
		assert.Equal(t, 1, wakes(t, a))
		assert.Zero(t, decisions(t, a))
		assert.Equal(t, "system true auto_approved_on_timeout", scan[string](t, `SELECT concat_ws(' ', actor_type, data->>'approved_by_timeout', data->>'reason_code')
			FROM record_entries WHERE subject_id = $1 AND action = 'approval.auto_approved'`, a.ID))
	})

	t.Run("APPR-044 APPR-045 the escalation list is told once and may answer", func(t *testing.T) {
		w := newWorld(t)
		channel := w.channel(t, "")
		w.route(t, func(r *approvals.Route) {
			r.ChannelIDs, r.EscalateTo, r.EscalateAfter = []string{channel}, []string{"cy"}, 30*time.Minute
		})
		a, b := w.action(t), w.action(t)
		_, err := w.s.Decide(t.Context(), w.scope, w.user("cy"), approve(a))
		require.ErrorIs(t, err, approvals.ErrNotApprover, "before the escalation")

		elapse(t, a.ID, 30*time.Minute)
		elapse(t, b.ID, 30*time.Minute)
		for range 2 {
			require.NoError(t, w.fire(t.Context(), a.ID, b.ID))
		}
		assert.True(t, scan[bool](t, `SELECT state = 'pending' AND escalated_at IS NOT NULL FROM approvals WHERE id = $1`, a.ID))
		assert.Equal(t, []string{"approval.requested", "approval.escalated"}, noticed(t, a))
		assert.Zero(t, wakes(t, a))

		_, err = w.s.Decide(t.Context(), w.scope, w.user("cy"), approve(a))
		require.NoError(t, err)
		_, err = w.s.Decide(t.Context(), w.scope, w.user("ana"), approve(b))
		require.NoError(t, err, "the first approvers keep their rights")
	})

	t.Run("APPR-036 a timer that fires again after the escalation changes nothing", func(t *testing.T) {
		w := newWorld(t)
		w.channel(t, "")
		w.route(t, func(r *approvals.Route) { r.EscalateTo, r.EscalateAfter = []string{"cy"}, 30*time.Minute })
		a := w.action(t)
		elapse(t, a.ID, 30*time.Minute)
		require.NoError(t, w.fire(t.Context(), a.ID))
		const marked = `SELECT escalated_at FROM approvals WHERE id = $1`
		first := scan[time.Time](t, marked, a.ID)

		execSQL(t, `INSERT INTO timers (kind, subject_id, project_id, fire_at) VALUES ('approval_escalation', $1, $2, now())`, a.ID, w.project)
		require.NoError(t, w.fire(t.Context(), a.ID))
		assert.Zero(t, scan[int](t, `SELECT count(*) FROM timers WHERE subject_id = $1 AND kind = 'approval_escalation'`, a.ID), "the timer was taken")
		assert.Equal(t, first, scan[time.Time](t, marked, a.ID))
		assert.Equal(t, []string{approvals.ActionRequested, approvals.ActionEscalated}, recorded(t, a))

		system := store.NewSystemScope("approvals test")
		require.NoError(t, w.q.RunInTx(store.PlatformContext(t.Context(), store.PlatformPipeline), func(ctx context.Context, q *store.Queries) error {
			again, err := q.EscalateApprovals(ctx, system, []string{a.ID})
			assert.Empty(t, again, "the write refuses it too, for a caller that read the approval before the escalation")
			return err
		}))
		assert.Equal(t, first, scan[time.Time](t, marked, a.ID))
	})

	t.Run("APPR-045 outcome escalate gives the time again once, and the end never moves", func(t *testing.T) {
		w := newWorld(t)
		w.route(t, func(r *approvals.Route) {
			r.EscalateTo, r.TimeoutOutcome = []string{"cy"}, string(approvals.TimeoutEscalate)
		})
		a := w.action(t)
		require.NotNil(t, a.ExpiresAt)
		require.NotNil(t, a.EscalateAt)
		assert.Equal(t, time.Hour, a.EscalateAt.Sub(a.RequestedAt))
		assert.Equal(t, 2*time.Hour, a.ExpiresAt.Sub(a.RequestedAt))
		elapse(t, a.ID, time.Hour)
		left := scan[time.Time](t, `SELECT expires_at FROM approvals WHERE id = $1`, a.ID)
		require.NoError(t, w.fire(t.Context(), a.ID))
		assert.True(t, scan[bool](t, `SELECT state = 'pending' AND escalated_at IS NOT NULL AND expires_at = $2 FROM approvals WHERE id = $1`, a.ID, left))

		elapse(t, a.ID, time.Hour)
		require.NoError(t, w.fire(t.Context(), a.ID))
		assert.Equal(t, approvals.StateExpired, state(t, a))
		assert.Equal(t, 1, wakes(t, a))
	})

	t.Run("APPR-047 the run ends while an approval waits", func(t *testing.T) {
		w := newWorld(t)
		w.channel(t, "")
		a := w.step(t, func(r *approvals.StepRequest) { r.Timeout = time.Hour })
		require.NoError(t, w.endRun(t.Context(), a.RunID))
		elapse(t, a.ID, time.Hour)
		require.NoError(t, w.fire(t.Context(), a.ID))

		assert.Equal(t, approvals.StateCanceled, settled(t, a))
		assert.Equal(t, []string{"approval.requested", "approval.completed"}, noticed(t, a))
		_, err := w.s.Decide(t.Context(), w.scope, w.user("ana"), approve(a))
		require.ErrorIs(t, err, approvals.ErrAlreadyDecided)
	})
}
