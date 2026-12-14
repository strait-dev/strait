//go:build integration

package approvals_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/approvals"
)

func TestRequest(t *testing.T) {
	t.Run("APPR-003 a pipeline step asks", func(t *testing.T) {
		w := newWorld(t)
		a := w.step(t, func(r *approvals.StepRequest) {
			r.Approvers, r.Timeout, r.Summary = []string{"ana"}, time.Hour, "Deploy"
		})

		assert.Equal(t, approvals.StatePending, a.State)
		assert.NotEmpty(t, a.StepRunID)
		assert.Empty(t, a.ActionID)
		assert.Equal(t, []string{"ana"}, a.Approvers)
		require.NotNil(t, a.ExpiresAt)
		assert.Equal(t, time.Hour, a.ExpiresAt.Sub(a.RequestedAt))
		assert.Equal(t, []string{"approval.requested"}, recorded(t, a))
		assert.Equal(t, []string{"approval.created"}, announced(t, a))
		assert.Zero(t, wakes(t, a))
	})

	t.Run("APPR-003 asking again returns the first approval", func(t *testing.T) {
		w := newWorld(t)
		w.channel(t, "")
		first := w.step(t, func(r *approvals.StepRequest) { r.Timeout = time.Hour })
		again := func(r *approvals.StepRequest) {
			r.StepRunID, r.RunID, r.Timeout = first.StepRunID, first.RunID, 2*time.Hour
		}

		assert.Equal(t, first.ID, w.step(t, again).ID)
		_, err := w.s.Decide(t.Context(), w.scope, w.user("ana"), approve(first))
		require.NoError(t, err)
		decided := w.step(t, again)
		assert.Equal(t, first.ID, decided.ID)
		assert.Equal(t, approvals.StateApproved, decided.State)
		assert.Equal(t, []string{"approval.requested", "approval.approved"}, recorded(t, first))
		assert.Equal(t, []string{"approval.requested", "approval.completed"}, noticed(t, first))
	})

	t.Run("APPR-009 a pipeline step may wait for ever", func(t *testing.T) {
		w := newWorld(t)
		a := w.step(t, nil)
		assert.Nil(t, a.ExpiresAt)
		assert.Zero(t, scan[int](t, `SELECT count(*) FROM timers WHERE subject_id = $1`, a.ID))
		require.NoError(t, w.fire(t.Context(), a.ID))
		assert.Equal(t, approvals.StatePending, state(t, a))
	})

	t.Run("APPR-042 only a pipeline step may ask for a timeout that approves", func(t *testing.T) {
		w := newWorld(t)
		a := w.step(t, func(r *approvals.StepRequest) { r.Timeout, r.TimeoutOutcome = time.Hour, approvals.TimeoutApprove })
		assert.Equal(t, "approve", a.TimeoutOutcome)
		_, err := approvalsDB.Pool.Exec(t.Context(), `UPDATE approvals SET action_id = pipeline_step_run_id, pipeline_step_run_id = NULL WHERE id = $1`, a.ID)
		require.ErrorContains(t, err, "approvals_action_timeout_check")
	})
}
