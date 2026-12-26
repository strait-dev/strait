package workflows

import (
	"encoding/json"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

func heldOn(attempt, maxAttempts int) store.WorkflowCallState {
	return store.WorkflowCallState{State: domain.RunStateRunning, Held: true, Attempt: attempt, MaxAttempts: maxAttempts}
}

func failedOutcome(e *StepError, step string) CallEnd {
	return CallEnd{Outcome: &Outcome{Outcome: OutcomeFailed, Met: new(1), Error: e, Step: step}}
}

func TestDeclaredErrorThatDoesNotRetryEndsFailed_WFL164(t *testing.T) { // WFL-169
	t.Parallel()
	noRetry := false
	e := &StepError{Type: "card_declined", Message: "the card was declined", Retry: &noRetry, Data: json.RawMessage(`{"code":"51"}`)}
	move := lifecycleDecider(t, failedOutcome(e, "")).decide(heldOn(1, 3))
	assert.Equal(t, domain.RunStateFailed, move.To, "expected: nobody needs to review it")
	assert.False(t, move.NextAttempt, "no retry")
	assert.Equal(t, domain.FailureReasonNonRetryable, move.Reason, "the reason of a declared failure")
	require.NotNil(t, move.Declared, "the caller gets the typed error")
	assert.Equal(t, "card_declined", move.Declared.Type)
	assert.JSONEq(t, `{"code":"51"}`, string(move.Declared.Data))
}

func TestDeclaredErrorThatRetriesUntilTheStepIsSpent(t *testing.T) { // WFL-165
	t.Parallel()
	key := uuid.New()
	state := heldOn(1, 3)
	state.Steps = map[uuid.UUID]store.JournalStepState{key: {State: StepFailed}}
	e := &StepError{Type: "rate_limited", Message: "slow down"}
	move := lifecycleDecider(t, failedOutcome(e, KeyText(key))).decide(state)
	assert.Equal(t, domain.RunStateDeadLetter, move.To, "every attempt failed (WFL-Q22)")
	assert.Equal(t, domain.FailureReasonJobError, move.Reason)
	require.NotNil(t, move.Declared)
	assert.Equal(t, "rate_limited", move.Declared.Type)
}

func TestUndeclaredErrorFollowsTheRetryPolicy_WFL166(t *testing.T) {
	t.Parallel()
	e := &StepError{Message: "TypeError: x is undefined"}
	first := lifecycleDecider(t, failedOutcome(e, "")).decide(heldOn(1, 3))
	assert.Equal(t, domain.RunStateQueued, first.To, "attempts are left")
	assert.True(t, first.NextAttempt)
	require.NotNil(t, first.DueAt, "the next attempt waits for the delay of the policy")

	last := lifecycleDecider(t, failedOutcome(e, "")).decide(heldOn(3, 3))
	assert.Equal(t, domain.RunStateDeadLetter, last.To, "after the last attempt")
	assert.Nil(t, last.Declared)
}

func TestParentCatchesTheTypedErrorOfItsChild(t *testing.T) { // WFL-168
	t.Parallel()
	declared := &domain.DeclaredError{Type: "out_of_stock", Message: "sku 7 is gone", Data: json.RawMessage(`{"sku":7}`)}
	got := ChildStepError(domain.RunStateFailed, declared, "")
	encoded, err := json.Marshal(got)
	require.NoError(t, err)
	var decoded StepError
	require.NoError(t, json.Unmarshal(encoded, &decoded))
	assert.Equal(t, "out_of_stock", decoded.Type, "the parent catches it by its type")
	assert.Equal(t, "sku 7 is gone", decoded.Message)
	assert.JSONEq(t, `{"sku":7}`, string(decoded.Data))
	require.NotNil(t, decoded.Retry)
	assert.False(t, *decoded.Retry, "the child used its own tries")
	assert.Equal(t, "job_error", decoded.Reason)

	for _, state := range []domain.RunStateName{domain.RunStateDeadLetter, domain.RunStateCanceled, domain.RunStateTimedOut} {
		plain := ChildStepError(state, nil, "")
		assert.Equal(t, ErrTypeChildFailed, plain.Type, state)
		assert.Equal(t, "job_error", plain.Reason)
		assert.Contains(t, plain.Message, string(state), "the message says how the child ended")
	}
	strait := ChildStepError(domain.RunStateFailed, &domain.DeclaredError{Type: "strait.too_many_steps"}, "journal full")
	assert.Equal(t, ErrTypeChildFailed, strait.Type, "a type of Strait is not the child's to give")
}

func TestEndStatesOfAWorkflowRun_WFL171(t *testing.T) {
	t.Parallel()
	noRetry := false
	key := uuid.New()
	spent := heldOn(1, 3)
	spent.Steps = map[uuid.UUID]store.JournalStepState{key: {State: StepFailed}}
	tests := []struct {
		name   string
		end    CallEnd
		state  store.WorkflowCallState
		want   domain.RunStateName
		reason domain.FailureReason
	}{
		{
			"declared, no retry", failedOutcome(&StepError{Type: "card_declined", Message: "x", Retry: &noRetry}, ""),
			heldOn(1, 3), domain.RunStateFailed, domain.FailureReasonNonRetryable,
		},
		{
			"declared, attempts used up", failedOutcome(&StepError{Type: "card_declined", Message: "x"}, KeyText(key)),
			spent, domain.RunStateDeadLetter, domain.FailureReasonJobError,
		},
		{
			"undeclared, attempts used up", failedOutcome(&StepError{Message: "x"}, ""),
			heldOn(3, 3), domain.RunStateDeadLetter, domain.FailureReasonJobError,
		},
		{
			"a type of Strait with no retry", failedOutcome(&StepError{Type: "strait.too_many_steps", Message: "x", Retry: &noRetry}, ""),
			heldOn(1, 3), domain.RunStateDeadLetter, domain.FailureReasonJobError,
		},
		{
			"code changed",
			CallEnd{Outcome: &Outcome{Outcome: OutcomeCodeChanged}},
			heldOn(1, 3), domain.RunStateDeadLetter, domain.FailureReasonCodeChanged,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			move := lifecycleDecider(t, tt.end).decide(tt.state)
			assert.Equal(t, tt.want, move.To)
			assert.Equal(t, tt.reason, move.Reason)
			require.NoError(t, domain.CheckRunFailureReason(move.To, move.Reason), "no other state is used")
		})
	}
}
