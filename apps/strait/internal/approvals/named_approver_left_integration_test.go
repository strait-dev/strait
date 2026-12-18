//go:build integration

package approvals_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/approvals"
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
	assert.Equal(t, approvals.StateApproved, settled(t, a))
}
