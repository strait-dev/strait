package workflows

import (
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

const testKey = "1b9261390f098d1fab646b52f6eb167b"

// Each outcome has the fields it needs and none it must not have, and an answer that holds two outcomes is
// refused rather than read as either.
func TestParseOutcome_Shapes_PROTO040(t *testing.T) {
	t.Parallel()
	ok := map[string]string{
		"completed":    `{"protocol":"1.0","outcome":"completed","met":2,"output":{"id":1}}`,
		"completed {}": `{"protocol":"1.0","outcome":"completed","met":0}`,
		"failed":       `{"protocol":"1.0","outcome":"failed","met":1,"error":{"message":"boom"}}`,
		"failed step":  `{"protocol":"1.0","outcome":"failed","met":1,"error":{"message":"boom"},"step":"` + testKey + `"}`,
		"waiting":      `{"protocol":"1.0","outcome":"waiting","met":2,"blocked":["` + testKey + `"]}`,
		"continue":     `{"protocol":"1.0","outcome":"continue","met":3}`,
		"code_changed": `{"protocol":"1.0","outcome":"code_changed","message":"step 2 moved"}`,
		"stopped":      `{"protocol":"1.0","outcome":"stopped"}`,
		"version_gone": `{"protocol":"1.0","outcome":"version_gone","code_version":"2026-12-14.1"}`,
	}
	for name, body := range ok {
		_, err := ParseOutcome([]byte(body))
		require.NoError(t, err, name)
	}
	bad := map[string]string{
		"two outcomes":         `{"protocol":"1.0","outcome":"completed","outcome":"failed","met":1,"error":{"message":"x"}}`,
		"completed with error": `{"protocol":"1.0","outcome":"completed","met":1,"error":{"message":"x"}}`,
		"failed without error": `{"protocol":"1.0","outcome":"failed","met":1}`,
		"waiting on nothing":   `{"protocol":"1.0","outcome":"waiting","met":1}`,
		"waiting with output":  `{"protocol":"1.0","outcome":"waiting","met":1,"blocked":["` + testKey + `"],"output":1}`,
		"no met":               `{"protocol":"1.0","outcome":"continue"}`,
		"no protocol":          `{"outcome":"continue","met":1}`,
		"unknown outcome":      `{"protocol":"1.0","outcome":"done","met":1}`,
		"bad key":              `{"protocol":"1.0","outcome":"waiting","met":1,"blocked":["ABC"]}`,
		"negative met":         `{"protocol":"1.0","outcome":"continue","met":-1}`,
		"output and ref":       `{"protocol":"1.0","outcome":"completed","met":1,"output":1,"output_ref":{"key":"k","size":1,"sha256":"00"}}`,
	}
	for name, body := range bad {
		_, err := ParseOutcome([]byte(body))
		assert.ErrorIs(t, err, errBadOutcome, name)
	}
}

// Untrusted JSON from the internet is refused when it is not plain JSON, and its depth is bounded.
func TestParseOutcome_JSONHazards_PROTO035(t *testing.T) {
	t.Parallel()
	deep := `{"protocol":"1.0","outcome":"completed","met":1,"output":` + strings.Repeat("[", 10000) + strings.Repeat("]", 10000) + `}`
	hazards := map[string]string{
		"NaN":          `{"protocol":"1.0","outcome":"completed","met":1,"output":NaN}`,
		"Infinity":     `{"protocol":"1.0","outcome":"completed","met":1,"output":Infinity}`,
		"invalid utf8": "{\"protocol\":\"1.0\",\"outcome\":\"completed\",\"met\":1,\"output\":\"\xff\"}",
		"deep":         deep,
		"too large":    `{"protocol":"1.0","outcome":"completed","met":1,"output":"` + strings.Repeat("a", MaxOutcomeBytes) + `"}`,
		"not json":     `<html>502</html>`,
	}
	for name, body := range hazards {
		_, err := ParseOutcome([]byte(body))
		assert.Error(t, err, name)
	}
}

func TestParseRefusal(t *testing.T) {
	t.Parallel()
	r, err := ParseRefusal([]byte(`{"protocol":"1.0","refusal":"invalid_signature"}`))
	require.NoError(t, err)
	assert.Equal(t, RefusalInvalidSignature, r.Refusal)
	_, err = ParseRefusal([]byte(`{"protocol":"1.0","refusal":"version_gone"}`))
	require.Error(t, err, "version_gone names the code that runs")
	_, err = ParseRefusal([]byte(`{"protocol":"1.0","refusal":"teapot"}`))
	require.Error(t, err)
}

func mustKey(t *testing.T) uuid.UUID {
	t.Helper()
	key, err := parseStepKey(testKey)
	require.NoError(t, err)
	return key
}

func held(attempt, maxAttempts int) store.WorkflowCallState {
	return store.WorkflowCallState{State: domain.RunStateRunning, Held: true, Attempt: attempt, MaxAttempts: maxAttempts}
}

func testDecider(end CallEnd) decider {
	policy, _ := parseRetryPolicy(nil)
	return decider{end: end, policy: policy, now: time.Unix(1_800_000_000, 0), random: 0.5}
}

// A call that failed and saved nothing is one more empty call: the run tries again on the next attempt after the
// delay of its policy (WFL-014), and at the limit of the run it goes to the dead letter queue (WFL-015).
func TestDecide_EmptyCalls_WFL014_WFL015(t *testing.T) {
	t.Parallel()
	d := testDecider(CallEnd{FailureReason: domain.FailureReasonUnreachable})

	move := d.decide(held(1, 3))
	assert.Equal(t, domain.RunStateQueued, move.To)
	assert.True(t, move.NextAttempt)
	require.NotNil(t, move.DueAt)
	assert.True(t, move.DueAt.After(d.now))

	last := held(3, 3)
	move = d.decide(last)
	assert.Equal(t, domain.RunStateDeadLetter, move.To)
	assert.Equal(t, domain.FailureReasonUnreachable, move.Reason)

	// A run that saved on attempt 3 has had no empty call before this one, so it is not the last.
	last.LastSavedAttempt = 3
	move = d.decide(last)
	assert.Equal(t, domain.RunStateQueued, move.To)
}

// A call that saved a step made progress: it goes on with the same attempt, whatever ended the call
// (specs/workflowcall, rule 5).
func TestDecide_ProgressKeepsTheAttempt(t *testing.T) {
	t.Parallel()
	state := held(3, 3)
	state.Saved = true
	move := testDecider(CallEnd{FailureReason: domain.FailureReasonUnreachable}).decide(state)
	assert.Equal(t, store.WorkflowCallMove{To: domain.RunStateQueued}, move)
	assert.Equal(t, 1, EmptyCalls(3, 3))
	assert.Equal(t, 2, EmptyCalls(4, 3))
	assert.Equal(t, 3, EmptyCalls(3, 0))
}

// A waiting outcome looks at the blocked rows under the lock: a row that resolved meanwhile queues the run at once,
// a failed try queues it for its next try, and only real waits put it to sleep (rule 3). A pause asked for while
// the call ran turns either into a pause (rule 4).
func TestDecide_WaitingLooksAgain(t *testing.T) {
	t.Parallel()
	key := mustKey(t)
	end := CallEnd{Outcome: &Outcome{Outcome: OutcomeWaiting, Blocked: []string{testKey}}}
	d := testDecider(end)
	next := d.now.Add(time.Minute)

	state := held(1, 3)
	state.Steps = map[uuid.UUID]store.JournalStepState{key: {State: StepWaiting}}
	assert.Equal(t, domain.RunStateWaiting, d.decide(state).To)

	state.Steps[key] = store.JournalStepState{State: StepCompleted}
	assert.Equal(t, store.WorkflowCallMove{To: domain.RunStateQueued}, d.decide(state))

	state.Steps[key] = store.JournalStepState{State: StepRunning, NextTry: &next}
	assert.Equal(t, store.WorkflowCallMove{To: domain.RunStateQueued, DueAt: &next}, d.decide(state))

	state.Steps[key] = store.JournalStepState{State: StepWaiting}
	state.PauseRequested = true
	assert.Equal(t, domain.RunStatePaused, d.decide(state).To)

	state.Steps = map[uuid.UUID]store.JournalStepState{}
	state.PauseRequested = false
	assert.True(t, d.decide(state).NextAttempt, "blocked on a row the journal does not hold is an empty call")
}

// A run the call no longer holds is left alone, and a limit that no call can meet ends the run at once.
func TestDecide_NotHeldAndFinal(t *testing.T) {
	t.Parallel()
	assert.Equal(t, store.WorkflowCallMove{}, testDecider(CallEnd{FailureReason: domain.FailureReasonCrash}).decide(store.WorkflowCallState{}))

	final := &store.WorkflowCallMove{To: domain.RunStateFailed, Reason: domain.FailureReasonNonRetryable}
	state := held(1, 3)
	state.PauseRequested = true
	assert.Equal(t, *final, testDecider(CallEnd{Final: final}).decide(state))
}

// A failed outcome with a step whose tries ran out, or with retry false, ends the run; a type of the customer with
// retry false is a failure the customer chose.
func TestDecide_Failed(t *testing.T) {
	t.Parallel()
	key := mustKey(t)
	no := false
	state := held(1, 3)
	state.Steps = map[uuid.UUID]store.JournalStepState{key: {State: StepFailed}}

	move := testDecider(CallEnd{Outcome: &Outcome{Outcome: OutcomeFailed, Error: &StepError{Message: "boom"}, Step: testKey}}).decide(state)
	assert.Equal(t, domain.RunStateDeadLetter, move.To)

	move = testDecider(CallEnd{Outcome: &Outcome{Outcome: OutcomeFailed, Error: &StepError{Type: "CardDeclined", Message: "no", Retry: &no}}}).decide(state)
	assert.Equal(t, domain.RunStateFailed, move.To)
	assert.Equal(t, domain.FailureReasonNonRetryable, move.Reason)
	require.NotNil(t, move.Declared)
	assert.Equal(t, "CardDeclined", move.Declared.Type)

	move = testDecider(CallEnd{Outcome: &Outcome{Outcome: OutcomeCodeChanged}}).decide(state)
	assert.Equal(t, domain.FailureReasonCodeChanged, move.Reason)
}

// A refusal that another call would meet the same way ends the run; version_gone waits and tries again.
func TestDecide_Refusals(t *testing.T) {
	t.Parallel()
	state := held(1, 3)
	assert.Equal(t, domain.RunStateFailed, testDecider(CallEnd{Refusal: &Refusal{Refusal: RefusalInvalidSignature}}).decide(state).To)
	move := testDecider(CallEnd{Refusal: &Refusal{Refusal: RefusalVersionGone, CodeVersion: "v"}}).decide(state)
	assert.Equal(t, domain.RunStateQueued, move.To)
	assert.False(t, move.NextAttempt)
	assert.True(t, testDecider(CallEnd{Refusal: &Refusal{Refusal: RefusalStaleSignature}}).decide(state).NextAttempt)
}
