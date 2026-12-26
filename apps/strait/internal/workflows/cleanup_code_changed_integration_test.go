//go:build integration

package workflows_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/workflows"
)

// WFL-283: the code changed between the end of a run and the call of its cleanup run. The cleanup run ends
// dead_letter with the reason code_changed at once, the run it cleans up for keeps its own end, and no second cleanup
// run is made, so no cleanup runs twice.
func TestDefer_WFL283_ACleanupRunOnChangedCodeEndsAtOnce(t *testing.T) {
	s := newSelectDB(t, "workflows-wfl283")
	run := s.registered(t, "")
	claim := s.claim(t, run)
	s.saveDefer(t, run, claim, "release")
	s.endCall(t, run, claim, store.WorkflowCallMove{To: domain.RunStateCompleted})
	cleanup, ok := s.cleanupRunOf(t, run)
	require.True(t, ok)
	_, err := s.pool.Exec(t.Context(), `UPDATE runs SET state = 'queued' WHERE id = $1 AND state = 'scheduled'`, cleanup)
	require.NoError(t, err)
	s.claim(t, cleanup)

	call, err := s.q.GetWorkflowCallRun(t.Context(), cleanup)
	require.NoError(t, err)
	_, err = s.engine(t, nil).End(t.Context(), s.scope(t), call, workflows.CallEnd{
		Outcome: &workflows.Outcome{Protocol: workflows.ProtocolVersion, Outcome: workflows.OutcomeCodeChanged},
	})
	require.NoError(t, err)

	end := s.endOf(t, cleanup)
	assert.Equal(t, string(domain.RunStateDeadLetter), end.state)
	assert.Equal(t, string(domain.FailureReasonCodeChanged), end.reason)
	assert.Nil(t, end.retryAt, "another call would meet the same code")
	assert.Equal(t, domain.RunStateCompleted, s.state(t, run), "the run keeps its own end")
	_, again := s.cleanupRunOf(t, cleanup)
	assert.False(t, again, "a cleanup run has no cleanup run")
	linked, ok := s.cleanupRunOf(t, run)
	require.True(t, ok)
	assert.Equal(t, cleanup, linked, "the run has the one cleanup run it had")
}
