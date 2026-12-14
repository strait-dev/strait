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

func ids(views []approvals.View) []string {
	listed := []string{}
	for i := range views {
		listed = append(listed, views[i].Approval.ID)
	}
	return listed
}

func TestRead(t *testing.T) {
	t.Run("APPR-060 people see what they may answer, asked for or answered, and an admin sees all", func(t *testing.T) {
		w := newWorld(t)
		w.route(t, nil)
		w.join(t, "asker", "pipelines:read")
		a := w.action(t)
		want := map[string]struct{ sees, approves bool }{
			"ana": {true, true}, "root": {true, false}, "asker": {true, false}, "cy": {false, false}, "viewer": {false, false}, "stranger": {false, false},
		}
		for person, want := range want {
			view, err := w.s.Get(t.Context(), w.scope, w.user(person), a.ID)
			views, listErr := w.s.List(t.Context(), w.scope, w.user(person), approvals.Filter{})
			require.NoError(t, listErr)
			if !want.sees {
				require.ErrorIs(t, err, approvals.ErrApprovalNotFound, person)
				require.EqualError(t, err, approvals.ErrApprovalNotFound.Error())
				assert.Empty(t, views, person)
				continue
			}
			require.NoError(t, err, person)
			assert.Equal(t, []string{a.ID}, ids(views), person)
			assert.Equal(t, want.approves, view.CanApprove, person)
			assert.Equal(t, want.approves, view.CanReject, person)
			assert.Equal(t, want.approves, views[0].CanApprove, person)
		}

		_, err := w.s.Decide(t.Context(), w.scope, w.user("ana"), reject(a))
		require.NoError(t, err)
		view, err := w.s.Get(t.Context(), w.scope, w.user("bo"), a.ID)
		require.NoError(t, err)
		assert.False(t, view.CanReject, "somebody else answered")
		require.NotNil(t, view.Decision)
		assert.Equal(t, "ana", view.Decision.ActorID)
		assert.Equal(t, approvals.ReasonTooRisky, view.Decision.ReasonCode)
	})

	t.Run("APPR-024 the person who asked may reject and not approve", func(t *testing.T) {
		w := newWorld(t)
		w.route(t, func(r *approvals.Route) { r.Approvers = []string{"asker", "ana"} })
		w.join(t, "asker", domain.ScopePipelinesWrite)
		a := w.action(t)
		view, err := w.s.Get(t.Context(), w.scope, w.user("asker"), a.ID)
		require.NoError(t, err)
		assert.False(t, view.CanApprove)
		assert.True(t, view.CanReject)
		require.NoError(t, approvals.SaveSettings(w.ctx(t), w.q, w.scope, approvals.Settings{AllowSelfApproval: true, ReasonCodes: []string{"ours"}}))
		view, err = w.s.Get(t.Context(), w.scope, w.user("asker"), a.ID)
		require.NoError(t, err)
		assert.True(t, view.CanApprove)
		assert.Equal(t, []string{"ours"}, view.OwnCodes)
	})

	t.Run("APPR-060 a state filter keeps its approvals and a wrong one is refused", func(t *testing.T) {
		w := newWorld(t)
		w.route(t, nil)
		open, done := w.action(t), w.action(t)
		_, err := w.s.Decide(t.Context(), w.scope, w.user("bo"), approve(done))
		require.NoError(t, err)
		for state, want := range map[string][]string{"": {done.ID, open.ID}, "pending": {open.ID}, "approved": {done.ID}, "expired": {}} {
			views, err := w.s.List(t.Context(), w.scope, w.user("ana"), approvals.Filter{State: state})
			require.NoError(t, err)
			assert.Equal(t, want, ids(views), state)
		}
		_, err = w.s.List(t.Context(), w.scope, w.user("ana"), approvals.Filter{State: "maybe"})
		require.ErrorIs(t, err, approvals.ErrInvalidRequest)
	})

	t.Run("APPR-025 a key sees and answers steps by its scopes", func(t *testing.T) {
		w := newWorld(t)
		w.route(t, nil)
		step, action := w.step(t, nil), w.action(t)
		key := access.Actor{Kind: access.KindAPIKey, ID: "apikey:1", ProjectID: w.project, Scopes: []string{domain.ScopePipelinesWrite}}
		views, err := w.s.List(t.Context(), w.scope, key, approvals.Filter{Waiting: true})
		require.NoError(t, err)
		assert.Equal(t, []string{step.ID}, ids(views))
		assert.True(t, views[0].CanApprove)

		reader := key
		reader.Scopes = []string{domain.ScopePipelinesRead}
		views, err = w.s.List(t.Context(), w.scope, reader, approvals.Filter{Waiting: true})
		require.NoError(t, err)
		assert.Empty(t, views)

		all := key
		all.Scopes = []string{domain.ScopeAll}
		view, err := w.s.Get(t.Context(), w.scope, all, action.ID)
		require.NoError(t, err)
		assert.False(t, view.CanApprove, "a held action takes a person")
	})

	t.Run("APPR-021 an approval of another project is not seen", func(t *testing.T) {
		mine, theirs := newWorld(t), newWorld(t)
		a := theirs.step(t, nil)
		_, err := mine.s.Get(t.Context(), mine.scope, mine.user("root"), a.ID)
		require.ErrorIs(t, err, approvals.ErrApprovalNotFound)
		_, err = mine.s.Get(t.Context(), theirs.scope, mine.user("root"), a.ID)
		require.ErrorIs(t, err, approvals.ErrApprovalNotFound)
	})
}
