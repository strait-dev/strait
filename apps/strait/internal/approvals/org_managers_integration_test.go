//go:build integration

package approvals_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/approvals"
	"strait/internal/domain"
)

// inOrg puts the world's project in a new organization and returns its id.
func (w *world) inOrg(t *testing.T) string {
	t.Helper()
	org := newID()
	execSQL(t, `INSERT INTO organizations (id, external_ref) VALUES ($1::uuid, $1::uuid::text)`, org)
	execSQL(t, `INSERT INTO projects (id, org_id) VALUES ($1, $2)`, w.project, org)
	return org
}

func orgMember(t *testing.T, org, person string, role domain.OrgRole) {
	t.Helper()
	execSQL(t, `INSERT INTO org_members (org_id, user_id, role) VALUES ($1, $2, $3)`, org, person, string(role))
}

// The founder's decision of 2026-12-15: an owner or admin of the organization
// answers approvals as every admin of the project, whatever project role they
// also hold: the higher of the two wins.
func TestOrgManagers(t *testing.T) {
	t.Run("APPR-020 an owner or admin of the organization without a project role sees and decides", func(t *testing.T) {
		for _, role := range []domain.OrgRole{domain.OrgRoleOwner, domain.OrgRoleAdmin} {
			w := newWorld(t)
			org := w.inOrg(t)
			orgMember(t, org, "boss", role)
			a := w.step(t, nil)
			named := w.step(t, func(r *approvals.StepRequest) { r.Approvers = []string{"ana"} })

			waiting, err := w.inbox(t, "boss", 0, "")
			require.NoError(t, err, role)
			require.Len(t, waiting, 1, role)
			assert.Equal(t, a.ID, waiting[0].ID, role)
			seen, err := w.s.List(t.Context(), w.scope, w.user("boss"), approvals.Filter{})
			require.NoError(t, err, role)
			assert.ElementsMatch(t, []string{a.ID, named.ID}, ids(seen), "an admin sees every approval")

			view, err := w.s.Get(t.Context(), w.scope, w.user("boss"), a.ID)
			require.NoError(t, err, role)
			assert.True(t, view.CanApprove, role)

			decided, err := w.s.Decide(t.Context(), w.scope, w.user("boss"), approve(a))
			require.NoError(t, err, role)
			assert.Equal(t, "boss", decided.Decision.ActorID)
			assert.Equal(t, approvals.StateApproved, state(t, a))
			assert.Equal(t, 1, wakes(t, a))

			_, err = w.s.Decide(t.Context(), w.scope, w.user("boss"), approve(named))
			require.ErrorIs(t, err, approvals.ErrApprovalNotFound, "a step that names its approvers takes no admin")
			assert.Equal(t, approvals.StatePending, state(t, named))
		}
	})

	t.Run("APPR-020 a plain member of the organization does not", func(t *testing.T) {
		w := newWorld(t)
		org := w.inOrg(t)
		orgMember(t, org, "pat", domain.OrgRoleMember)
		a := w.step(t, nil)

		waiting, err := w.inbox(t, "pat", 0, "")
		require.NoError(t, err)
		assert.Empty(t, waiting)
		seen, err := w.s.List(t.Context(), w.scope, w.user("pat"), approvals.Filter{})
		require.NoError(t, err)
		assert.Empty(t, seen)
		_, err = w.s.Get(t.Context(), w.scope, w.user("pat"), a.ID)
		require.ErrorIs(t, err, approvals.ErrApprovalNotFound)
		_, err = w.s.Decide(t.Context(), w.scope, w.user("pat"), approve(a))
		require.Error(t, err)
		assert.Equal(t, approvals.StatePending, state(t, a))
		assert.Zero(t, decisions(t, a))
	})

	t.Run("APPR-020 an admin of the organization who is a project viewer decides as an admin", func(t *testing.T) {
		w := newWorld(t)
		org := w.inOrg(t)
		a := w.step(t, nil)
		_, err := w.s.Decide(t.Context(), w.scope, w.user("viewer"), approve(a))
		require.Error(t, err, "a viewer alone may not decide")
		assert.Equal(t, approvals.StatePending, state(t, a))

		orgMember(t, org, "viewer", domain.OrgRoleAdmin)
		waiting, err := w.inbox(t, "viewer", 0, "")
		require.NoError(t, err)
		require.Len(t, waiting, 1)
		assert.Equal(t, a.ID, waiting[0].ID)
		decided, err := w.s.Decide(t.Context(), w.scope, w.user("viewer"), approve(a))
		require.NoError(t, err)
		assert.Equal(t, "viewer", decided.Decision.ActorID)
		assert.Equal(t, approvals.StateApproved, state(t, a))

		own := w.step(t, func(r *approvals.StepRequest) { r.RequestedBy = "viewer" })
		_, err = w.s.Decide(t.Context(), w.scope, w.user("viewer"), approve(own))
		require.ErrorIs(t, err, approvals.ErrNotApprover, "self approval stays refused")
		assert.Equal(t, approvals.StatePending, state(t, own))
	})

	t.Run("APPR-021 an admin of another organization does not", func(t *testing.T) {
		mine, theirs := newWorld(t), newWorld(t)
		mine.inOrg(t)
		other := theirs.inOrg(t)
		orgMember(t, other, "stranger", domain.OrgRoleOwner)
		a := mine.step(t, nil)

		waiting, err := mine.inbox(t, "stranger", 0, "")
		require.NoError(t, err)
		assert.Empty(t, waiting)
		_, err = mine.s.Get(t.Context(), mine.scope, mine.user("stranger"), a.ID)
		require.ErrorIs(t, err, approvals.ErrApprovalNotFound)
		_, err = mine.s.Decide(t.Context(), mine.scope, mine.user("stranger"), approve(a))
		require.Error(t, err)
		assert.Equal(t, approvals.StatePending, state(t, a))
		assert.Zero(t, decisions(t, a))
	})

	t.Run("APPR-024 an admin of the organization may not approve what they asked for", func(t *testing.T) {
		w := newWorld(t)
		org := w.inOrg(t)
		orgMember(t, org, "boss", domain.OrgRoleAdmin)
		a := w.step(t, func(r *approvals.StepRequest) { r.RequestedBy = "boss" })

		view, err := w.s.Get(t.Context(), w.scope, w.user("boss"), a.ID)
		require.NoError(t, err)
		assert.False(t, view.CanApprove)
		assert.True(t, view.CanReject)
		_, err = w.s.Decide(t.Context(), w.scope, w.user("boss"), approve(a))
		require.ErrorIs(t, err, approvals.ErrNotApprover)
		assert.Equal(t, approvals.StatePending, state(t, a))

		_, err = w.s.Decide(t.Context(), w.scope, w.user("boss"), reject(a))
		require.NoError(t, err)
		assert.Equal(t, approvals.StateRejected, state(t, a))
	})

	t.Run("APPR-021 an owner or admin of another organization decides nothing here, though it decides there", func(t *testing.T) {
		for _, role := range []domain.OrgRole{domain.OrgRoleOwner, domain.OrgRoleAdmin} {
			mine, theirs := newWorld(t), newWorld(t)
			mine.inOrg(t)
			other := theirs.inOrg(t)
			orgMember(t, other, "stranger", role)
			a := mine.step(t, nil)
			at := theirs.step(t, nil)

			_, err := theirs.s.Decide(t.Context(), theirs.scope, theirs.user("stranger"), approve(at))
			require.NoError(t, err, "%s decides in its own organization", role)

			waiting, err := mine.inbox(t, "stranger", 0, "")
			require.NoError(t, err, role)
			assert.Empty(t, waiting, role)
			seen, err := mine.s.List(t.Context(), mine.scope, mine.user("stranger"), approvals.Filter{})
			require.NoError(t, err, role)
			assert.Empty(t, seen, role)
			_, err = mine.s.Decide(t.Context(), mine.scope, mine.user("stranger"), approve(a))
			require.Error(t, err, role)
			_, err = mine.s.Decide(t.Context(), mine.scope, mine.user("stranger"), reject(a))
			require.Error(t, err, role)
			assert.Equal(t, approvals.StatePending, state(t, a), role)
			assert.Zero(t, decisions(t, a), role)
		}
	})

	t.Run("APPR-024 an owner or admin of the organization, or an admin of the project, who requested may not approve", func(t *testing.T) {
		for _, who := range []struct {
			name, person string
			role         domain.OrgRole
		}{
			{name: "organization owner", person: "boss", role: domain.OrgRoleOwner},
			{name: "organization admin", person: "boss", role: domain.OrgRoleAdmin},
			{name: "project admin", person: "root"},
		} {
			w := newWorld(t)
			org := w.inOrg(t)
			if who.role != "" {
				orgMember(t, org, who.person, who.role)
			}
			own := w.step(t, func(r *approvals.StepRequest) { r.RequestedBy = who.person })
			_, err := w.s.Decide(t.Context(), w.scope, w.user(who.person), approve(own))
			require.ErrorIs(t, err, approvals.ErrNotApprover, who.name)
			assert.Equal(t, approvals.StatePending, state(t, own), who.name)
			assert.Zero(t, decisions(t, own), who.name)

			orgMember(t, org, "deputy", domain.OrgRoleAdmin)
			_, err = w.s.Decide(t.Context(), w.scope, w.user("deputy"), approve(own))
			require.NoError(t, err, "another admin still decides: %s", who.name)
			assert.Equal(t, approvals.StateApproved, state(t, own), who.name)
		}
	})

	t.Run("APPR-020 a removal from the organization takes the right away at once", func(t *testing.T) {
		w := newWorld(t)
		org := w.inOrg(t)
		orgMember(t, org, "boss", domain.OrgRoleAdmin)
		a := w.step(t, nil)
		execSQL(t, `UPDATE org_members SET role = 'member' WHERE org_id = $1 AND user_id = 'boss'`, org)
		_, err := w.s.Decide(t.Context(), w.scope, w.user("boss"), approve(a))
		require.Error(t, err)
		assert.Equal(t, approvals.StatePending, state(t, a))
	})
}
