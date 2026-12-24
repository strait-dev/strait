//go:build integration

package workflows_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/workflows"
)

// cleanupCall is a cleanup run whose first call holds its claim, for a parent that registered the cleanups named.
// It has the default timeout of 5 minutes, from now on: the lease of the parent's call has ended.
func (s *selectDB) cleanupCall(t *testing.T, defers ...string) workflows.Caller {
	t.Helper()
	run := s.registered(t, "")
	claim := s.claim(t, run)
	for _, name := range defers {
		s.saveDefer(t, run, claim, name)
	}
	s.endCall(t, run, claim, store.WorkflowCallMove{To: domain.RunStateCompleted})
	cleanup, ok := s.cleanupRunOf(t, run)
	require.True(t, ok)
	_, err := s.pool.Exec(t.Context(),
		`UPDATE runs SET state = 'queued', deadline_at = now() + interval '5 minutes' WHERE id = $1 AND state = 'scheduled'`, cleanup)
	require.NoError(t, err)
	return workflows.Caller{RunID: cleanup, ProjectID: s.project, Attempt: 1, Claim: s.claim(t, cleanup), Cleanup: true}
}

// saveCleanup saves one try of a cleanup through the Saver, as a cleanup call does. A nil failure is a try that
// passed.
func saveCleanup(t *testing.T, saver *workflows.Saver, caller workflows.Caller, name string, try int, failure *workflows.StepError) workflows.SavedStep {
	t.Helper()
	step := workflows.StepWrite{Name: name, Type: string(domain.StepTypeCleanup), State: workflows.StepCompleted, Attempt: try}
	if failure != nil {
		step.State, step.Error = workflows.StepFailed, failure
	}
	reply, err := saver.Save(t.Context(), caller, &workflows.SaveRequest{Steps: []workflows.StepWrite{step}})
	require.NoError(t, err)
	require.Len(t, reply.Saved, 1)
	require.True(t, reply.Saved[0].Fresh, "the try is written")
	return reply.Saved[0]
}

// WFL-149: a cleanup that fails once and then passes. The failed try is saved as running with the time of the next
// one, the call that waits for it puts the cleanup run back in the queue due then, and the next call finds the
// second try to run.
func TestCleanupRetry_WFL149_AFailedCleanupIsTriedAgainAndPasses(t *testing.T) {
	s := newSelectDB(t, "workflows-cleanup-retry-passes")
	caller := s.cleanupCall(t, "refund")
	saver := workflows.NewSaver(s.q)

	failed := saveCleanup(t, saver, caller, "refund", 1, &workflows.StepError{Type: "Error", Message: "the bank is down"})
	require.Equal(t, workflows.StepRunning, failed.State, "the cleanup has tries left")
	require.NotNil(t, failed.RetryInMs)
	require.Positive(t, *failed.RetryInMs)

	callRun, err := s.q.GetWorkflowCallRun(t.Context(), caller.RunID)
	require.NoError(t, err)
	met := 1
	move, err := s.engine(t, nil).End(t.Context(), s.scope(t), callRun, workflows.CallEnd{Outcome: &workflows.Outcome{
		Protocol: workflows.ProtocolVersion, Outcome: workflows.OutcomeWaiting, Met: &met,
		Blocked: []string{workflows.KeyText(domain.StepKey("", "refund", 0))},
	}})
	require.NoError(t, err)
	require.Equal(t, domain.RunStateQueued, move.To)
	require.NotNil(t, move.DueAt, "the next call starts at the next try")

	caller.Claim = s.claim(t, caller.RunID)
	passed := saveCleanup(t, saver, caller, "refund", 2, nil)
	assert.Equal(t, workflows.StepCompleted, passed.State)
	s.endCall(t, caller.RunID, caller.Claim, store.WorkflowCallMove{To: domain.RunStateCompleted})
	assert.Equal(t, domain.RunStateCompleted, s.state(t, caller.RunID))
}

// WFL-149: a cleanup is tried as often as the policy says, 3 times by default, and is then saved as failed, and an error
// with retry false or of a type another try cannot help ends it at once.
func TestCleanupRetry_WFL149_ACleanupEndsFailedAtTheEndOfItsTries(t *testing.T) {
	s := newSelectDB(t, "workflows-cleanup-retry-ends")
	caller := s.cleanupCall(t, "refund", "release", "report")
	saver := workflows.NewSaver(s.q)
	down := &workflows.StepError{Type: "Error", Message: "the bank is down"}

	for try := 1; try < domain.DefaultWorkflowAttempts; try++ {
		require.Equal(t, workflows.StepRunning, saveCleanup(t, saver, caller, "refund", try, down).State)
	}
	last := saveCleanup(t, saver, caller, "refund", domain.DefaultWorkflowAttempts, down)
	assert.Equal(t, workflows.StepFailed, last.State, "the policy gives no more tries")
	assert.Nil(t, last.RetryInMs)

	final := saveCleanup(t, saver, caller, "release", 1, &workflows.StepError{Type: "Error", Message: "no such lock", Retry: new(false)})
	assert.Equal(t, workflows.StepFailed, final.State, "the code asked for no other try")
	useless := saveCleanup(t, saver, caller, "report", 1, &workflows.StepError{Type: "strait.not_json", Message: "a cycle"})
	assert.Equal(t, workflows.StepFailed, useless.State)
}

// WFL-150: the cleanups of a run go one after another inside the timeout of the cleanup run. A next try that would
// start only after that timeout is never made: the cleanup is saved as failed at once, so the cleanups after it
// still run.
func TestCleanupRetry_WFL150_ATryAfterTheTimeoutDoesNotHoldBackTheNextCleanup(t *testing.T) {
	s := newSelectDB(t, "workflows-cleanup-retry-deadline")
	caller := s.cleanupCall(t, "release", "refund")
	saver := workflows.NewSaver(s.q)
	busy := func(after time.Duration) *workflows.StepError {
		return &workflows.StepError{Type: "Error", Message: "come back later", RetryAfterMs: after.Milliseconds()}
	}
	inTime := saveCleanup(t, saver, caller, "refund", 1, busy(time.Minute))
	require.Equal(t, workflows.StepRunning, inTime.State, "a try inside the timeout is made")
	tooLate := saveCleanup(t, saver, caller, "refund", 2, busy(6*time.Minute))
	assert.Equal(t, workflows.StepFailed, tooLate.State, "the run would time out before the third try")

	assert.Equal(t, workflows.StepCompleted, saveCleanup(t, saver, caller, "release", 1, nil).State)
}
