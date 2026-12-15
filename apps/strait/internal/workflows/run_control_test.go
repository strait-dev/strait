package workflows

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

func TestPauseRequestEndsTheCallPausedAfterItsStepIsSaved(t *testing.T) { // WFL-099
	t.Parallel()
	held := store.WorkflowCallState{State: domain.RunStateRunning, Held: true, Attempt: 1, MaxAttempts: 3, PauseRequested: true}
	waitKey := uuid.New()
	tests := []struct {
		name    string
		outcome Outcome
		state   store.WorkflowCallState
	}{
		{
			"continue after the step in flight was saved",
			Outcome{Outcome: OutcomeContinue, Met: new(1)},
			withSaved(held, true),
		},
		{"continue before any step was saved", Outcome{Outcome: OutcomeContinue, Met: new(0)}, held},
		{
			"every branch blocked",
			Outcome{Outcome: OutcomeWaiting, Met: new(1), Blocked: []string{KeyText(waitKey)}},
			withSteps(held, map[uuid.UUID]store.JournalStepState{waitKey: {State: StepWaiting}}),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			move := lifecycleDecider(t, CallEnd{Outcome: &tt.outcome}).decide(tt.state)
			assert.Equal(t, domain.RunStatePaused, move.To, "no next call goes out while the run is paused")
			assert.False(t, move.NextAttempt, "a pause never counts against the run")
		})
	}
}

func withSaved(state store.WorkflowCallState, saved bool) store.WorkflowCallState {
	state.Saved = saved
	return state
}

func withSteps(state store.WorkflowCallState, steps map[uuid.UUID]store.JournalStepState) store.WorkflowCallState {
	state.Steps = steps
	return state
}

func TestResumeGoesBackToTheWaitOnlyWhenNothingChanged(t *testing.T) { // WFL-100
	t.Parallel()
	tests := []struct {
		name                    string
		pausedGeneration        int64
		pausedWaits, waits      int
		generation              int64
		attemptOpen, wantToWait bool
	}{
		{"nothing changed", 7, 2, 2, 7, true, true},
		{"a wait resolved while paused", 7, 2, 3, 7, true, false},
		{"the run moved since the pause", 7, 2, 2, 9, true, false},
		{"no suspended attempt", 7, 2, 2, 7, false, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got := store.ResumesToWaiting(tt.pausedGeneration, tt.pausedWaits, tt.generation, tt.waits, tt.attemptOpen)
			assert.Equal(t, tt.wantToWait, got)
		})
	}
}

func TestControlsCancelWithAReason(t *testing.T) { // WFL-101
	t.Parallel()
	db := &lifecycleStore{control: store.WorkflowRunControl{From: domain.RunStateRunning, To: domain.RunStateCanceled, Changed: true}}
	controls := NewControls(db, nil)
	scope := lifecycleScope(t, uuid.NewString())

	out, err := controls.Cancel(context.Background(), scope, "run-1", "  ")
	require.NoError(t, err)
	assert.Equal(t, domain.RunStateCanceled, out.To)
	assert.Equal(t, DefaultCancelReason, db.reason)

	_, err = controls.Cancel(context.Background(), scope, "run-1", " the order was refunded ")
	require.NoError(t, err)
	assert.Equal(t, "the order was refunded", db.reason)
}

func TestControlsOfAnEndedRunChangeNothing(t *testing.T) { // WFL-102
	t.Parallel()
	db := &lifecycleStore{controlErr: store.ErrWorkflowRunFinal}
	controls := NewControls(db, nil)
	scope := lifecycleScope(t, uuid.NewString())

	_, err := controls.Cancel(context.Background(), scope, "run-1", "")
	require.ErrorIs(t, err, store.ErrWorkflowRunFinal)
	_, err = controls.Pause(context.Background(), scope, "run-1")
	require.ErrorIs(t, err, store.ErrWorkflowRunFinal)
	_, err = controls.Resume(context.Background(), scope, "run-1")
	require.ErrorIs(t, err, store.ErrWorkflowRunFinal)
}

func TestControlsResumeAnnouncesTheQueuedRun(t *testing.T) { // WFL-100
	t.Parallel()
	db := &lifecycleStore{control: store.WorkflowRunControl{To: domain.RunStateQueued, Changed: true}}
	announced := false
	controls := NewControls(db, store.WorkflowAnnounceFunc(func(context.Context, store.DBTX, []*domain.JobRun) error {
		announced = true
		return nil
	}))
	_, err := controls.Resume(context.Background(), lifecycleScope(t, uuid.NewString()), "run-1")
	require.NoError(t, err)
	require.NotNil(t, db.announce, "the ready event is sent in the transaction of the resume")
	require.NoError(t, db.announce.AnnounceQueuedInTx(context.Background(), nil, nil))
	assert.True(t, announced)
}

func TestRunTimeoutCutsTheCallShort(t *testing.T) { // WFL-103
	t.Parallel()
	deadline := time.Now().Add(2 * time.Second)
	run := &store.WorkflowCallRun{Mode: domain.ExecutionModeHTTP, DeadlineAt: &deadline}
	budget, timeout := Durations(run)
	assert.LessOrEqual(t, timeout, 2*time.Second, "the call is canceled at the deadline of the run")
	assert.LessOrEqual(t, budget, timeout)

	far := time.Now().Add(time.Hour)
	run.DeadlineAt = &far
	_, timeout = Durations(run)
	assert.Equal(t, DefaultHTTPTimeout, timeout, "a deadline further than the timeout changes nothing")
}
