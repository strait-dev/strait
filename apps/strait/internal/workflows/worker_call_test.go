package workflows

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"strait/internal/dispatch"
	"strait/internal/dispatch/workertask"
	"strait/internal/domain"
	"strait/internal/store"
	workerv1 "strait/internal/workers/proto/workerv1"
)

const workerRunID = "0190f4d4-7c2a-7b7e-9a4e-6f1d2c3b4a59"

// workerCallStore is fakeCallStore with the state the end of a call sees set by the test.
type workerCallStore struct {
	fakeCallStore

	state store.WorkflowCallState
}

func (f *workerCallStore) EndWorkflowCall(_ context.Context, _ store.ProjectScope, _ store.WorkflowCallEnd, decide func(store.WorkflowCallState) store.WorkflowCallMove) (store.WorkflowCallMove, error) {
	move := decide(f.state)
	f.ended = append(f.ended, move)
	return move, nil
}

func newWorkerCallStore() *workerCallStore {
	return &workerCallStore{
		run: store.WorkflowCallRun{
			RunID: workerRunID, ProjectID: "0190f4d4-7c2a-7b7e-9a4e-6f1d2c3b4a61", EnvironmentID: "env",
			WorkflowID: "wf-id", Workflow: "checkout", CodeVersion: "v7", Queue: "default",
			State: domain.RunStateRunning, Attempt: 1, MaxAttempts: 3, Claim: 4, IdempotencyKey: "ik",
			Payload: json.RawMessage(`{"order":1}`), Mode: domain.ExecutionModeWorker,
		},
		state: store.WorkflowCallState{State: domain.RunStateRunning, Held: true, Attempt: 1, MaxAttempts: 3, Saved: true, Rows: 1},
	}
}

// fakeWorkflowWorkers records the call it was given and answers with task or err.
type fakeWorkflowWorkers struct {
	calls []*workertask.WorkflowCall
	task  *workertask.Result
	err   error
}

func (f *fakeWorkflowWorkers) WorkflowDispatch(_ context.Context, call *workertask.WorkflowCall) (*workertask.Result, error) {
	f.calls = append(f.calls, call)
	return f.task, f.err
}

func newWorkerEngine(t *testing.T, db CallStore, workers dispatch.WorkflowWorkers) *Engine {
	t.Helper()
	engine, err := NewEngine(db, EngineConfig{RunTokenKey: "key", Workers: workers})
	require.NoError(t, err)
	return engine
}

// DISP-007: a run whose version runs on workers is sent to the worker plane with its workflow, code version,
// claim and journal, and the outcome the worker answered ends the call as an HTTP outcome does.
func TestEngineRunCall_WorkerTarget_DISP007(t *testing.T) {
	t.Parallel()
	db := newWorkerCallStore()
	workers := &fakeWorkflowWorkers{task: &workertask.Result{
		Status: workertask.StatusSuccess,
		Output: json.RawMessage(`{"protocol":"1.0","outcome":"completed","met":1,"output":{"ok":true}}`),
	}}
	engine := newWorkerEngine(t, db, workers)

	move, err := engine.RunCall(t.Context(), workerRunID, 4)
	require.NoError(t, err)
	assert.Equal(t, domain.RunStateCompleted, move.To)
	assert.JSONEq(t, `{"ok":true}`, string(move.Result))

	require.Len(t, workers.calls, 1)
	call := workers.calls[0]
	assert.Equal(t, "checkout", call.Workflow)
	assert.Equal(t, "v7", call.CodeVersion)
	assert.Equal(t, "env", call.EnvironmentID)
	assert.Equal(t, "ik", call.IdempotencyKey)
	assert.Equal(t, DefaultMaxSteps, call.MaxSteps)
	assert.Positive(t, call.Timeout)
	assert.Equal(t, workerRunID, call.Run.ID)
	assert.Equal(t, "wf-id", call.Run.JobID)
	assert.Equal(t, "default", call.Run.QueueName)
	assert.Equal(t, int64(4), call.Run.ClaimGeneration)
	assert.Equal(t, domain.RunKindWorkflow, call.Run.Kind)
	assert.Equal(t, domain.ExecutionModeWorker, call.Run.ExecutionMode)

	var sent workerv1.WorkflowCall
	require.NoError(t, proto.Unmarshal(call.Call, &sent))
	assert.Equal(t, "checkout", sent.GetWorkflow())
	assert.Equal(t, "v7", sent.GetCodeVersion())
	assert.Equal(t, int32(InlineBytes), sent.GetLimits().GetInlineBytes())
}

// DISP-008: a call that reached no worker spends no attempt. The run is queued again on its attempt after a
// short wait, or paused when a pause was asked for, and no empty call is counted.
func TestEngineRunCall_NoWorkerKeepsTheAttempt_DISP008(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name  string
		err   error
		pause bool
		to    domain.RunStateName
		wait  time.Duration
	}{
		{name: "no worker serves the version", err: dispatch.ErrNoWorkerForJob, to: domain.RunStateQueued, wait: noWorkerWait},
		{name: "no worker of the queue", err: dispatch.ErrNoWorkerAvailable, to: domain.RunStateQueued, wait: unsentWait},
		{name: "offered but not sent", err: dispatch.ErrCallNotSent, to: domain.RunStateQueued, wait: unsentWait},
		{name: "pause asked for", err: dispatch.ErrNoWorkerForJob, pause: true, to: domain.RunStatePaused},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			db := newWorkerCallStore()
			db.state.PauseRequested = tc.pause
			engine := newWorkerEngine(t, db, &fakeWorkflowWorkers{err: tc.err})

			before := time.Now()
			move, err := engine.RunCall(t.Context(), workerRunID, 4)
			require.NoError(t, err)
			assert.Equal(t, tc.to, move.To)
			assert.False(t, move.NextAttempt, "no code ran, so the attempt is not spent")
			if tc.wait > 0 {
				require.NotNil(t, move.DueAt)
				assert.WithinDuration(t, before.Add(tc.wait), *move.DueAt, time.Second)
			}
		})
	}
}

// DISP-109: a worker that left while it held the call, or an answer with no outcome, fails the call. A call
// that saved nothing spends its attempt; a call that saved steps keeps them and spends none.
func TestEngineRunCall_WorkerLostFailsTheCall_DISP109(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name   string
		task   *workertask.Result
		err    error
		reason domain.FailureReason
	}{
		{name: "worker lost", err: dispatch.ErrWorkerLost, reason: domain.FailureReasonCrash},
		{name: "task requeued", err: dispatch.ErrCallRequeued, reason: domain.FailureReasonCrash},
		{name: "no outcome", task: &workertask.Result{Status: "failed", Error: "boom"}, reason: failureReasonBadAnswer},
		{name: "outcome not json", task: &workertask.Result{Status: workertask.StatusSuccess, Output: json.RawMessage(`nope`)}, reason: failureReasonBadAnswer},
		{name: "other error", err: errors.New("stream closed"), reason: domain.FailureReasonSystemError},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			workers := &fakeWorkflowWorkers{task: tc.task, err: tc.err}

			// The call saved nothing: the attempt is spent and the run is queued for the next one.
			db := newWorkerCallStore()
			db.state.Saved = false
			move, err := newWorkerEngine(t, db, workers).RunCall(t.Context(), workerRunID, 4)
			require.NoError(t, err)
			assert.Equal(t, domain.RunStateQueued, move.To)
			assert.True(t, move.NextAttempt)
			assert.NotEmpty(t, move.Error)

			// The last attempt saved nothing either: the run is dead lettered with the reason of the failure.
			db = newWorkerCallStore()
			db.state.Saved = false
			db.state.Attempt = db.state.MaxAttempts
			move, err = newWorkerEngine(t, db, workers).RunCall(t.Context(), workerRunID, 4)
			require.NoError(t, err)
			assert.Equal(t, domain.RunStateDeadLetter, move.To)
			assert.Equal(t, tc.reason, move.Reason)

			// The worker saved steps before it left: those stay saved, no attempt is spent, and the next call
			// replays them instead of running them again.
			db = newWorkerCallStore()
			move, err = newWorkerEngine(t, db, workers).RunCall(t.Context(), workerRunID, 4)
			require.NoError(t, err)
			assert.Equal(t, store.WorkflowCallMove{To: domain.RunStateQueued}, move)
		})
	}
}

// A worker-mode run with no worker plane wired is not a call the engine can make.
func TestEngineRunCall_WorkerModeWithoutWorkers(t *testing.T) {
	t.Parallel()
	engine := newWorkerEngine(t, newWorkerCallStore(), nil)
	_, err := engine.RunCall(t.Context(), workerRunID, 4)
	require.ErrorIs(t, err, ErrNotHTTPCall)
}

// WFL-224: an answer that comes after its engine stopped ends the call only while its claim still holds the
// run; an answer of an older claim changes nothing.
func TestEngineFinishWorkerCall_WFL224(t *testing.T) {
	t.Parallel()
	db := newWorkerCallStore()
	engine := newWorkerEngine(t, db, &fakeWorkflowWorkers{})
	answer := workertask.Result{Status: workertask.StatusSuccess, Output: json.RawMessage(`{"protocol":"1.0","outcome":"completed","met":1,"output":1}`)}

	move, err := engine.FinishWorkerCall(t.Context(), workerRunID, 3, answer)
	require.NoError(t, err)
	assert.Equal(t, store.WorkflowCallMove{}, move)
	assert.Empty(t, db.ended)

	move, err = engine.FinishWorkerCall(t.Context(), workerRunID, 4, answer)
	require.NoError(t, err)
	assert.Equal(t, domain.RunStateCompleted, move.To)
	assert.Len(t, db.ended, 1)
}
