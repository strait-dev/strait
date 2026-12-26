//go:build integration

package approvals_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/access"
	"strait/internal/approvals"
	"strait/internal/domain"
)

func TestDecide(t *testing.T) {
	for id, verdict := range map[string]struct {
		answer        func(*approvals.Approval) approvals.Answer
		state, action string
	}{
		"APPR-014 a listed approver approves": {approve, approvals.StateApproved, approvals.ActionApproved},
		"APPR-015 a listed approver rejects":  {reject, approvals.StateRejected, approvals.ActionRejected},
	} {
		t.Run(id, func(t *testing.T) {
			w := newWorld(t)
			w.route(t, nil)
			a := w.action(t)
			answer := verdict.answer(a)
			answer.Note = "looked at the invoice"
			got, err := w.s.Decide(t.Context(), w.scope, w.user("ana"), answer)
			require.NoError(t, err)

			assert.False(t, got.Repeated)
			assert.Equal(t, verdict.state, got.Approval.State)
			assert.NotNil(t, got.Approval.DecidedAt)
			assert.Equal(t, answer.ReasonCode, got.Decision.ReasonCode)
			assert.Equal(t, verdict.state, state(t, a))
			assert.Equal(t, "ana user looked at the invoice dashboard", scan[string](t,
				`SELECT concat_ws(' ', decided_by, decided_by_type, note, channel) FROM approval_decisions WHERE approval_id = $1`, a.ID))
			assert.Equal(t, 1, wakes(t, a))
			assert.Equal(t, verdict.state, scan[string](t, `SELECT outcome FROM approval_test_runs WHERE id = $1`, a.RunID))
			assert.Equal(t, []string{"approval.requested", verdict.action}, recorded(t, a))
			assert.Equal(t, []string{"approval.created", "approval.state_changed"}, announced(t, a))
		})
	}

	t.Run("APPR-017 APPR-018 a bad reason code changes nothing", func(t *testing.T) {
		w := newWorld(t)
		w.route(t, nil)
		a := w.action(t)
		for _, code := range []string{"", "because"} {
			answer := approve(a)
			answer.ReasonCode = code
			_, err := w.s.Decide(t.Context(), w.scope, w.user("ana"), answer)
			require.ErrorIs(t, err, approvals.ErrUnknownReasonCode)
		}
		assert.Equal(t, approvals.StatePending, state(t, a))
		assert.Equal(t, []string{"approval.requested"}, recorded(t, a))

		require.NoError(t, approvals.SaveSettings(w.ctx(t), w.q, w.scope, approvals.Settings{ReasonCodes: []string{"because"}}))
		answer := approve(a)
		answer.ReasonCode = "because"
		_, err := w.s.Decide(t.Context(), w.scope, w.user("ana"), answer)
		require.NoError(t, err)
	})

	t.Run("APPR-019 a member who is no approver learns nothing and leaves a trace", func(t *testing.T) {
		w := newWorld(t)
		w.route(t, nil)
		a := w.action(t)
		_, refused := w.s.Decide(t.Context(), w.scope, w.user("cy"), approve(a))
		_, missing := w.s.Decide(t.Context(), w.scope, w.user("cy"), approve(&approvals.Approval{ID: newID()}))

		require.ErrorIs(t, refused, approvals.ErrNotApprover)
		require.ErrorIs(t, refused, approvals.ErrApprovalNotFound)
		require.ErrorIs(t, missing, approvals.ErrApprovalNotFound)
		assert.Equal(t, missing.Error(), refused.Error())
		assert.Equal(t, approvals.StatePending, state(t, a))
		assert.Zero(t, decisions(t, a))
		assert.Zero(t, wakes(t, a))
		assert.Equal(t, []string{"approval.requested", approvals.ActionRefused}, recorded(t, a))
		assert.Equal(t, "cy", scan[string](t, `SELECT actor_id FROM record_entries WHERE subject_id = $1 AND action = $2`, a.ID, approvals.ActionRefused))
	})

	t.Run("APPR-020 a member without the approve permission", func(t *testing.T) {
		w := newWorld(t)
		a := w.step(t, func(r *approvals.StepRequest) { r.Approvers = []string{"viewer", "stranger"} })
		for _, person := range []string{"viewer", "stranger"} {
			_, err := w.s.Decide(t.Context(), w.scope, w.user(person), approve(a))
			require.ErrorIs(t, err, access.ErrForbidden)
		}
		assert.Equal(t, approvals.StatePending, state(t, a))
		assert.Equal(t, []string{"approval.requested"}, recorded(t, a))
	})

	t.Run("APPR-024 the person who asked may approve only when the project allows it", func(t *testing.T) {
		w := newWorld(t)
		w.route(t, nil)
		a, err := w.requestAction(t.Context(), approvals.ActionRequest{
			ActionID: newID(), RunID: w.run(t), Subject: approvals.Subject{RiskTier: "critical"}, RequestedBy: "apikey:0198f1a2-0000-7000-8000-0000000000aa", OnBehalfOf: "ana",
		})
		require.NoError(t, err)
		_, err = w.s.Decide(t.Context(), w.scope, w.user("ana"), approve(a))
		require.ErrorIs(t, err, approvals.ErrNotApprover)
		assert.Equal(t, approvals.StatePending, state(t, a))

		require.NoError(t, approvals.SaveSettings(w.ctx(t), w.q, w.scope, approvals.Settings{AllowSelfApproval: true}))
		_, err = w.s.Decide(t.Context(), w.scope, w.user("ana"), approve(a))
		require.NoError(t, err)
	})

	t.Run("APPR-023 APPR-025 a key approves a pipeline step and never a held action", func(t *testing.T) {
		w := newWorld(t)
		key := access.Actor{Kind: access.KindAPIKey, ID: "apikey:0198f1a2-0000-7000-8000-0000000000aa", ProjectID: w.project, Scopes: []string{domain.PermissionPipelinesWrite}}
		w.route(t, func(r *approvals.Route) { r.Approvers = []string{key.ID} })
		held, step := w.action(t), w.step(t, nil)

		_, err := w.s.Decide(t.Context(), w.scope, key, approve(held))
		require.ErrorIs(t, err, approvals.ErrNotApprover)
		assert.Equal(t, approvals.StatePending, state(t, held))
		got, err := w.s.Decide(t.Context(), w.scope, key, approve(step))
		require.NoError(t, err)
		assert.Equal(t, "api_key", got.Decision.ActorType)
	})

	t.Run("APPR-026 APPR-031 the same person twice", func(t *testing.T) {
		w := newWorld(t)
		w.route(t, nil)
		a := w.action(t)
		answer := approve(a)
		answer.IdempotencyKey = "click-1"
		first, err := w.s.Decide(t.Context(), w.scope, w.user("ana"), answer)
		require.NoError(t, err)

		other := reject(a)
		other.IdempotencyKey = "click-1"
		for _, repeat := range []approvals.Answer{answer, approve(a), other} {
			again, err := w.s.Decide(t.Context(), w.scope, w.user("ana"), repeat)
			require.NoError(t, err)
			assert.True(t, again.Repeated)
			assert.Equal(t, first.Decision.ID, again.Decision.ID)
			assert.Equal(t, approvals.StateApproved, again.Approval.State)
		}
		_, err = w.s.Decide(t.Context(), w.scope, w.user("ana"), reject(a))
		require.ErrorIs(t, err, approvals.ErrAlreadyDecided, "a change of mind is not a repeat")
		_, err = w.s.Decide(t.Context(), w.scope, w.user("bo"), answer)
		require.ErrorIs(t, err, approvals.ErrAlreadyDecided, "the key is the person's own")
		assert.Equal(t, 1, decisions(t, a))
		assert.Equal(t, 1, wakes(t, a))
		assert.Equal(t, []string{"approval.requested", "approval.approved"}, recorded(t, a))
	})

	t.Run("APPR-023 APPR-086 APPR-087 the decision of a step is a Record entry with the actor", func(t *testing.T) {
		w := newWorld(t)
		a := w.step(t, nil)
		_, err := w.s.Decide(t.Context(), w.scope, w.user("bo"), reject(a))
		require.NoError(t, err)
		assert.Equal(t, "bo user "+a.StepRunID+" rejected too_risky", scan[string](t, `
			SELECT concat_ws(' ', actor_id, actor_type, data->>'step_run_id', data->>'status', data->>'reason_code')
			FROM record_entries WHERE subject_id = $1 AND action = 'approval.rejected'`, a.ID))
		chain, err := w.q.VerifyAuditChain(w.ctx(t), w.project)
		require.NoError(t, err)
		assert.True(t, chain.Valid)
	})
}
