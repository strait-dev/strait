//go:build integration && longtest

package approvals_test

import (
	"testing"

	"github.com/stretchr/testify/require"

	"strait/internal/approvals"
	"strait/internal/domain"
	"strait/internal/testutil/tracelog"
)

var approvalModel = tracelog.Model{Spec: "../../specs/approval/Approval.tla"}

// approvalState reads the variables of specs/approval the test can see.
func approvalState(t *testing.T, a *approvals.Approval) tracelog.State {
	t.Helper()
	var state, by string
	var wakes int
	var ended bool
	require.NoError(t, approvalsDB.Pool.QueryRow(t.Context(), `
		SELECT a.state, COALESCE(d.decided_by, 'nobody'), r.wakes, r.ended
		FROM approvals a
		JOIN approval_test_runs r ON r.id = a.run_id
		LEFT JOIN approval_decisions d ON d.approval_id = a.id
		WHERE a.id = $1`, a.ID).Scan(&state, &by, &wakes, &ended))
	run := "waiting"
	switch {
	case ended:
		run = "canceled"
	case wakes > 0:
		run = "queued"
	}
	return tracelog.State{"now": 0, "state": state, "by": by, "run": run, "wakes": wakes}
}

func decided(verdict approvals.Verdict) string {
	if verdict == approvals.VerdictReject {
		return approvals.StateRejected
	}
	return approvals.StateApproved
}

// TestConform_ApprovalOrgManagers holds the decisions of an owner or admin of the
// organization with no project role to the model of one approval. In the model
// they are one of People, whose right is read in the transaction of the answer.
func TestConform_ApprovalOrgManagers(t *testing.T) {
	decide := func(t *testing.T, l *tracelog.Log, w *world, a *approvals.Approval, person string, answer approvals.Answer) {
		t.Helper()
		require.NoError(t, l.Do("Decide", func() (tracelog.State, error) {
			if _, err := w.s.Decide(t.Context(), w.scope, w.user(person), answer); err != nil {
				return nil, err
			}
			return approvalState(t, a), nil
		}, person, decided(answer.Verdict)))
	}

	t.Run("APPR-020 an admin of the organization decides and repeats the answer", func(t *testing.T) {
		var l tracelog.Log
		w := newWorld(t)
		orgMember(t, w.inOrg(t), "ben", domain.OrgRoleAdmin)
		a := w.step(t, nil)
		l.See(approvalState(t, a))
		decide(t, &l, w, a, "ben", approve(a))
		again, err := w.s.Decide(t.Context(), w.scope, w.user("ben"), approve(a))
		require.NoError(t, err)
		require.True(t, again.Repeated)
		l.See(approvalState(t, a))
		tracelog.Conform(t, &l, approvalModel)
	})

	t.Run("APPR-020 an admin of the organization who loses the role cannot decide, and a member then does", func(t *testing.T) {
		var l tracelog.Log
		w := newWorld(t)
		org := w.inOrg(t)
		orgMember(t, org, "ben", domain.OrgRoleOwner)
		a := w.step(t, nil)
		l.See(approvalState(t, a))
		require.NoError(t, l.Do("Revoke", func() (tracelog.State, error) {
			execSQL(t, `UPDATE org_members SET role = 'member' WHERE org_id = $1 AND user_id = 'ben'`, org)
			return approvalState(t, a), nil
		}, "ben"))
		_, err := w.s.Decide(t.Context(), w.scope, w.user("ben"), approve(a))
		require.Error(t, err)
		l.See(approvalState(t, a))
		decide(t, &l, w, a, "ana", reject(a))
		tracelog.Conform(t, &l, approvalModel)
	})
}
