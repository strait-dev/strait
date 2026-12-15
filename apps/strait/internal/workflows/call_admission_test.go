package workflows

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

// uncalledStore holds one running workflow run under claim 3 and records how its claim was ended.
type uncalledStore struct {
	lifecycleStore

	run   store.WorkflowCallRun
	ends  []store.WorkflowCallEnd
	moves []store.WorkflowCallMove
}

func (s *uncalledStore) GetWorkflowCallRun(context.Context, string) (*store.WorkflowCallRun, error) {
	run := s.run
	return &run, nil
}

func (s *uncalledStore) EndWorkflowCall(_ context.Context, _ store.ProjectScope, end store.WorkflowCallEnd, decide func(store.WorkflowCallState) store.WorkflowCallMove) (store.WorkflowCallMove, error) {
	s.ends = append(s.ends, end)
	move := decide(store.WorkflowCallState{State: "running", Held: true, Attempt: 1, MaxAttempts: 3})
	s.moves = append(s.moves, move)
	return move, nil
}

// A claim that its cost budget refused, or whose admission could not be decided, ends with no call and no charge:
// refused, the run fails non_retryable as a job run a budget blocks; undecided, it is queued again after the given
// delay. A claim the run has moved past is left alone (specs/budgets, WorkflowAdmits).
func TestEndUncalledClaimsChargeNothing(t *testing.T) {
	t.Parallel()
	running := store.WorkflowCallRun{
		RunID: "run-1", ProjectID: "00000000-0000-0000-0000-000000000001", State: domain.RunStateRunning, Attempt: 1, Claim: 3,
	}

	db := &uncalledStore{run: running}
	engine := newLifecycleEngine(t, db)
	move, err := engine.RefuseCall(t.Context(), "run-1", 3, "budget exhausted")
	require.NoError(t, err)
	assert.Equal(t, domain.RunStateFailed, move.To)
	assert.Equal(t, domain.FailureReasonNonRetryable, move.Reason)
	move, err = engine.DeferCall(t.Context(), "run-1", 3, time.Minute)
	require.NoError(t, err)
	assert.Equal(t, domain.RunStateQueued, move.To)
	assert.Nil(t, move.DueAt, "the delay goes to the store, which adds it to the database clock")
	assert.Equal(t, time.Minute, move.DueIn)
	require.Len(t, db.ends, 2)
	for _, end := range db.ends {
		assert.Nil(t, end.Charge, "a claim that made no call is charged nothing")
		assert.Equal(t, int64(3), end.Claim)
	}

	moved := &uncalledStore{run: running}
	moved.run.Claim = 4
	move, err = newLifecycleEngine(t, moved).RefuseCall(t.Context(), "run-1", 3, "budget exhausted")
	require.NoError(t, err)
	assert.Empty(t, move.To)
	assert.Empty(t, moved.ends, "a claim the run moved past is not ended")
}

// A call is charged what a call of its mode costs once it went out, and nothing when it never did (specs/budgets,
// WfCallEnd).
func TestCallChargeCountsOnlyCallsThatWentOut(t *testing.T) {
	t.Parallel()
	worker := &store.WorkflowCallRun{Mode: domain.ExecutionModeWorker}
	http := &store.WorkflowCallRun{Mode: domain.ExecutionModeHTTP}

	assert.Equal(t, &store.WorkflowCallCharge{AmountMicroUSD: domain.WorkerRunCostMicroUSD, Mode: "worker"},
		callCharge(worker, CallEnd{Outcome: &Outcome{}}))
	assert.Equal(t, &store.WorkflowCallCharge{AmountMicroUSD: domain.HTTPRunCostMicroUSD, Mode: "http"},
		callCharge(http, CallEnd{Failure: errors.New("timeout"), FailureReason: domain.FailureReasonCrash}))
	assert.Nil(t, callCharge(http, CallEnd{Final: &store.WorkflowCallMove{To: domain.RunStateFailed}}), "decided before the call")
	assert.Nil(t, callCharge(worker, CallEnd{Unserved: &Unserved{}}), "reached no worker")
	assert.Nil(t, callCharge(http, CallEnd{Failure: errors.New("sign"), FailureReason: domain.FailureReasonSystemError}),
		"failed before the request was sent")
}
