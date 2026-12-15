package workflows

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

func TestCleanupCallCarriesTheJournalOfItsParent(t *testing.T) { // WFL-144, WFL-146, WFL-152
	t.Parallel()
	parentID, cleanupID := uuid.Must(uuid.NewV7()).String(), uuid.Must(uuid.NewV7()).String()
	db := &lifecycleStore{
		journals: map[string][]store.JournalRow{
			parentID: {
				{Key: uuid.New(), Name: "charge", Type: "run", State: StepCompleted, Result: json.RawMessage(`{"id":1}`)},
				{Key: uuid.New(), Name: "refund", Type: "defer", State: StepCompleted, Order: 1},
				{Key: uuid.New(), Name: "unlock", Type: "defer", State: StepCompleted, Order: 2},
			},
		},
		parents: map[string]store.WorkflowCleanupParent{cleanupID: {RunID: parentID, IdempotencyKey: "order-42"}},
	}
	engine := newLifecycleEngine(t, db)
	run := deadlineRun(nil, 1, 1)
	run.RunID, run.Cleanup, run.IdempotencyKey = cleanupID, true, ""
	scope := lifecycleScope(t, run.ProjectID)

	raw, err := engine.Body(context.Background(), scope, run, DefaultHTTPBudget, DefaultHTTPTimeout)
	require.NoError(t, err)
	var body CallBody
	require.NoError(t, json.Unmarshal(raw, &body))
	require.NotNil(t, body.Cleanup, "the call is a cleanup call")
	publicParent, err := publicRunID(parentID)
	require.NoError(t, err)
	assert.Equal(t, publicParent, body.Cleanup.RunID)
	assert.Equal(t, 3, body.Cleanup.Steps)
	orders := map[string]int{}
	for _, step := range body.Cleanup.Journal {
		if step.Type == "defer" {
			orders[step.Name] = step.Order
		}
	}
	assert.Equal(t, map[string]int{"refund": 1, "unlock": 2}, orders, "the client runs them from the highest order down")
	assert.Equal(t, "order-42", body.IdempotencyKey, "each cleanup has the key of its defer row in the parent")
	assert.Equal(t, "order-42", run.IdempotencyKey, "the header copies the body")
	assert.Empty(t, body.Journal, "the cleanup run starts with no history of its own")
}

func TestCallOfARunThatIsNoCleanupRun(t *testing.T) { // WFL-153
	t.Parallel()
	engine := newLifecycleEngine(t, &lifecycleStore{})
	run := deadlineRun(nil, 1, 1)
	raw, err := engine.Body(context.Background(), lifecycleScope(t, run.ProjectID), run, DefaultHTTPBudget, DefaultHTTPTimeout)
	require.NoError(t, err)
	var body map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(raw, &body))
	assert.NotContains(t, body, "cleanup")
}

func TestCleanupRunWithoutItsParentIsNotCalled(t *testing.T) { // WFL-155
	t.Parallel()
	engine := newLifecycleEngine(t, &lifecycleStore{})
	run := deadlineRun(nil, 1, 1)
	run.Cleanup = true
	_, err := engine.Body(context.Background(), lifecycleScope(t, run.ProjectID), run, DefaultHTTPBudget, DefaultHTTPTimeout)
	require.ErrorIs(t, err, store.ErrRunNotFound, "a run is never given the cleanups of a run it was not made for")
}

func TestFailedCleanupEndsTheCleanupRunFailed(t *testing.T) { // WFL-149, WFL-150
	t.Parallel()
	end := CallEnd{Outcome: &Outcome{
		Outcome: OutcomeFailed, Met: new(3),
		Error: &StepError{Type: ErrTypeCleanupFailed, Message: "refund used up its tries"},
	}}
	state := store.WorkflowCallState{State: domain.RunStateRunning, Held: true, Attempt: 1, MaxAttempts: 3}
	move := lifecycleDecider(t, end).decide(state)
	assert.Equal(t, domain.RunStateFailed, move.To, "the other cleanups ran; another call would find the same journal")
	assert.Equal(t, domain.FailureReasonNonRetryable, move.Reason)
	assert.False(t, move.NextAttempt)
	require.NotNil(t, move.Declared)
	assert.Equal(t, ErrTypeCleanupFailed, move.Declared.Type)
}
