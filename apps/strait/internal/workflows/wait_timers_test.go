package workflows

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

// WFL-088: a child that completed gives its result to the invoke step of its parent.
func TestInvoke_WFL088_ACompletedChildGivesItsResult(t *testing.T) {
	t.Parallel()
	got := childResult(&store.WorkflowChildEnd{
		WaitID: "w", ParentRunID: "p", State: domain.RunStateCompleted, Result: json.RawMessage(`{"sent":true}`),
	})
	assert.Equal(t, StepCompleted, got.StepState)
	assert.Equal(t, store.WorkflowWaitResolved, got.WaitState)
	assert.JSONEq(t, `{"sent":true}`, string(got.Result))

	empty := childResult(&store.WorkflowChildEnd{State: domain.RunStateCompleted})
	assert.JSONEq(t, "null", string(empty.Result), "a child that returned nothing gives null")
}

// WFL-091: a child that failed with a typed error gives the parent that error, by type and not tried again; any
// other end is strait.child_failed, whose message has the state of the child.
func TestInvoke_WFL091_AFailedChildReachesItsParentAsATypedError(t *testing.T) {
	t.Parallel()
	typed := childResult(&store.WorkflowChildEnd{
		State: domain.RunStateFailed, Declared: json.RawMessage(`{"type":"card_declined","message":"no","retry":true}`),
	})
	require.Equal(t, StepFailed, typed.StepState)
	var e StepError
	require.NoError(t, json.Unmarshal(typed.Error, &e))
	assert.Equal(t, "card_declined", e.Type)
	require.NotNil(t, e.Retry)
	assert.False(t, *e.Retry, "the child used its own tries")
	assert.Equal(t, "job_error", e.Reason)

	for _, state := range []domain.RunStateName{domain.RunStateDeadLetter, domain.RunStateCanceled, domain.RunStateTimedOut} {
		plain := childResult(&store.WorkflowChildEnd{State: state, Error: "boom"})
		require.NoError(t, json.Unmarshal(plain.Error, &e))
		assert.Equal(t, ErrTypeChildFailed, e.Type, state)
		assert.Contains(t, e.Message, "boom")
		assert.Equal(t, "job_error", e.Reason)
		assert.Contains(t, e.Message, string(state))
	}
}

// WFL-098: the child of an invoke ends by the earlier of its own timeout and its parent's deadline.
func TestInvoke_WFL098_TheChildDeadlineIsNeverLaterThanTheParents(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 12, 15, 9, 0, 0, 0, time.UTC)
	parent := now.Add(time.Minute)
	assert.Equal(t, parent, *ChildDeadline(&parent, time.Hour, now))
	assert.Equal(t, now.Add(time.Second), *ChildDeadline(&parent, time.Second, now))
	assert.Nil(t, ChildDeadline(nil, 0, now))
}
