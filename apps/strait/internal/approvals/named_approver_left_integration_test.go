//go:build integration

package approvals_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/approvals"
	"strait/internal/domain"
)

// APPR-096: when the only approver a pipeline step names has left the project, an admin answers, as for a route that
// names nobody who is left. While the approver is there, the admin stays out.
func TestStepWhoseOnlyApproverLeft_APPR096(t *testing.T) {
	w := newWorld(t)
	a := w.step(t, func(r *approvals.StepRequest) { r.Approvers = []string{"ana"} })
	_, err := w.s.Decide(t.Context(), w.scope, w.user("root"), approve(a))
	require.ErrorIs(t, err, approvals.ErrNotApprover)

	w.leave(t, "ana")
	_, err = w.s.Decide(t.Context(), w.scope, w.user("root"), approve(a))
	require.NoError(t, err, "nobody can answer this step any more")
	assert.Equal(t, approvals.StateApproved, state(t, a))
}

// APPR-096: the admins stay out while anybody the step names can still answer: by role, through the organization, or
// as a key, which is no member and cannot leave.
func TestStepWithAnApproverLeftKeepsAdminsOut_APPR096(t *testing.T) {
	w := newWorld(t)
	role := w.join(t, "dee", domain.PermissionPipelinesWrite)
	byRole := w.step(t, func(r *approvals.StepRequest) { r.Approvers = []string{"ana", "role:" + role} })
	byKey := w.step(t, func(r *approvals.StepRequest) {
		r.Approvers = []string{"ana", "apikey:0198f1a2-0000-7000-8000-0000000000aa"}
	})
	w.leave(t, "ana")
	for _, a := range []*approvals.Approval{byRole, byKey} {
		_, err := w.s.Decide(t.Context(), w.scope, w.user("root"), approve(a))
		require.ErrorIs(t, err, approvals.ErrNotApprover)
	}

	w.leave(t, "dee")
	_, err := w.s.Decide(t.Context(), w.scope, w.user("bo"), approve(byRole))
	require.ErrorIs(t, err, approvals.ErrNotApprover, "a member who is no admin stays out")
	_, err = w.s.Decide(t.Context(), w.scope, w.user("root"), approve(byRole))
	require.NoError(t, err)
}
