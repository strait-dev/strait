package workflows

import (
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

// WFL-165 and WFL-Q22: a declared error that retries follows the policy: while the step has tries left the run goes
// back to the queue, due when the next try may start, and when every try failed the run is a dead_letter with the
// reason job_error and the typed error kept.
func TestDeclaredErrorThatRetries_WFL165_FollowsThePolicyThenEndsDeadLetter(t *testing.T) {
	t.Parallel()
	key := uuid.New()
	next := time.Now().Add(7 * time.Second)
	waiting := CallEnd{Outcome: &Outcome{Outcome: OutcomeWaiting, Blocked: []string{KeyText(key)}}}
	state := heldOn(1, 3)
	state.Steps = map[uuid.UUID]store.JournalStepState{key: {State: StepRunning, NextTry: &next}}
	retry := lifecycleDecider(t, waiting).decide(state)
	assert.Equal(t, domain.RunStateQueued, retry.To, "a try is left")
	require.NotNil(t, retry.DueAt)
	assert.True(t, retry.DueAt.Equal(next), "the next try waits for the delay of the policy")
	assert.Zero(t, retry.Reason)

	e := &StepError{Type: "rate_limited", Message: "slow down"}
	state.Steps = map[uuid.UUID]store.JournalStepState{key: {State: StepFailed}}
	spent := lifecycleDecider(t, failedOutcome(e, KeyText(key))).decide(state)
	assert.Equal(t, domain.RunStateDeadLetter, spent.To, "every try failed")
	assert.Equal(t, domain.FailureReasonJobError, spent.Reason)
	assert.False(t, spent.NextAttempt)
	require.NotNil(t, spent.Declared)
	assert.Equal(t, "rate_limited", spent.Declared.Type, "the typed error is kept")
	assert.Equal(t, "slow down", spent.Error)
}

// WFL-169 and WFL-Q22: a declared failure with retry false ends the run failed with the reason non_retryable and
// stores the typed error; the dead_letter of an exhausted step has job_error instead.
func TestDeclaredFailure_WFL169_StoresItsReason(t *testing.T) {
	t.Parallel()
	noRetry := false
	e := &StepError{Type: "card_declined", Message: "declined", Retry: &noRetry}
	move := lifecycleDecider(t, failedOutcome(e, "")).decide(heldOn(1, 3))
	assert.Equal(t, domain.RunStateFailed, move.To)
	assert.Equal(t, domain.FailureReasonNonRetryable, move.Reason)
	assert.Equal(t, "declined", move.Error)
	require.NotNil(t, move.Declared)
	assert.Equal(t, "card_declined", move.Declared.Type)

	// A type of Strait with retry false is no choice of the customer: dead letter, reason job_error.
	strait := &StepError{Type: "strait.too_many_steps", Message: "full", Retry: &noRetry}
	move = lifecycleDecider(t, failedOutcome(strait, "")).decide(heldOn(1, 3))
	assert.Equal(t, domain.RunStateDeadLetter, move.To)
	assert.Equal(t, domain.FailureReasonJobError, move.Reason)
}

// WFL-149 and WFL-Q21: a cleanup that fails keeps its tries by the policy: while a try is left the cleanup run goes
// back to the queue due at its next try, and when a cleanup used up its tries the cleanup run ends failed.
func TestFailedCleanup_WFL149_RetriesByThePolicyThenEndsFailed(t *testing.T) {
	t.Parallel()
	key := uuid.New()
	next := time.Now().Add(3 * time.Second)
	waiting := CallEnd{Outcome: &Outcome{Outcome: OutcomeWaiting, Blocked: []string{KeyText(key)}}}
	state := heldOn(1, 3)
	state.Steps = map[uuid.UUID]store.JournalStepState{key: {State: StepRunning, NextTry: &next}}
	retry := lifecycleDecider(t, waiting).decide(state)
	assert.Equal(t, domain.RunStateQueued, retry.To)
	require.NotNil(t, retry.DueAt)
	assert.True(t, retry.DueAt.Equal(next), "the retry of the cleanup follows the policy")

	end := CallEnd{Outcome: &Outcome{
		Outcome: OutcomeFailed, Met: new(1), Error: &StepError{Type: ErrTypeCleanupFailed, Message: "1 cleanups failed"},
	}}
	last := heldOn(1, 3)
	last.Cleanup = true
	move := lifecycleDecider(t, end).decide(last)
	assert.Equal(t, domain.RunStateFailed, move.To)
	assert.Equal(t, domain.FailureReasonNonRetryable, move.Reason)
	require.NotNil(t, move.Declared)
	assert.Equal(t, ErrTypeCleanupFailed, move.Declared.Type)
}

// RUNS-118: code_changed on a workflow run goes straight to dead_letter with the reason code_changed, with no new
// attempt, no timer and no retry, whatever attempt the call was on.
func TestCodeChanged_RUNS118_GoesStraightToDeadLetterWithoutARetry(t *testing.T) {
	t.Parallel()
	for _, attempt := range []int{1, 2} {
		move := endOf(t, changedEnd(), store.WorkflowCallState{Attempt: attempt, MaxAttempts: 5})
		requireCodeChanged(t, move)
	}
}
