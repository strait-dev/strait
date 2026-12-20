//go:build integration

package approvals_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/approvals"
	"strait/internal/domain"
)

// leave removes the people from the project.
func (w *world) leave(t *testing.T, people ...string) {
	t.Helper()
	execSQL(t, `DELETE FROM project_member_roles WHERE project_id = $1 AND user_id = ANY($2)`, w.project, people)
}

// APPR-095: a step that names no approver and has no time limit still waits when everybody who could answer has left,
// and whoever gets the permission next answers it.
func TestStepWithoutNamesOutlivesItsApprovers_APPR095(t *testing.T) {
	w := newWorld(t)
	a := w.step(t, nil)
	require.Nil(t, a.ExpiresAt)
	w.leave(t, "ana", "bo", "cy", "root")
	_, err := w.s.Decide(t.Context(), w.scope, w.user("ana"), approve(a))
	require.Error(t, err)
	assert.Equal(t, approvals.StatePending, state(t, a))

	w.join(t, "dee", domain.PermissionPipelinesWrite)
	_, err = w.s.Decide(t.Context(), w.scope, w.user("dee"), approve(a))
	require.NoError(t, err)
	assert.Equal(t, approvals.StateApproved, settled(t, a))
}
