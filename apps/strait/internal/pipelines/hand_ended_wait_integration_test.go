//go:build integration

package pipelines_test

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/approvals"
	"strait/internal/domain"
	"strait/internal/store"
)

// openWaits is how many waits of the pipeline run are still open.
func (s *timerStack) openWaits(t *testing.T, pipelineRunID string) int {
	t.Helper()
	return s.countRows(t, `SELECT count(*) FROM run_waits WHERE pipeline_run_id = $1 AND status = 'waiting'`, pipelineRunID)
}

// elapseAll makes every timer of the kinds due now, as the clock reaching them would.
func (s *timerStack) elapseAll(t *testing.T, kinds ...store.TimerKind) {
	t.Helper()
	_, err := s.db.Pool.Exec(context.Background(),
		`UPDATE timers SET fire_at = now() - interval '1 second' WHERE kind = ANY($1::text[])`, kinds)
	require.NoError(t, err)
}

// PIPE-265: an operator who skips or completes a step that waits for an event ends its wait with it, so the next event
// on the key goes to the step that still waits. The timer of the closed wait stays (specs/lockorder, EndLeavesTimer)
// and changes nothing when it fires.
func TestConform_PIPE265_AStepEndedByHandClosesItsWait(t *testing.T) {
	ctx := context.Background()
	for name, end := range map[string]struct {
		move   func(*timerStack, string) error
		status domain.StepRunStatus
	}{
		"skip": {
			func(s *timerStack, id string) error { return s.callback.SkipStep(ctx, id, "old", "not needed", "") },
			domain.StepSkipped,
		},
		"complete": {
			func(s *timerStack, id string) error {
				return s.callback.ForceCompleteStep(ctx, id, "old", json.RawMessage(`{"by":"hand"}`))
			},
			domain.StepCompleted,
		},
	} {
		t.Run(name, func(t *testing.T) {
			s := newTimerStack(t)
			run := s.run(t, waitStep("old", "paid"), waitStep("live", "paid", "old"))
			require.NoError(t, end.move(s, run.ID))
			assert.Equal(t, 1, s.openWaits(t, run.ID), "only the step that still waits has an open wait")

			s.send(t, "paid", `{"n":1}`)
			s.deliver(t)
			assert.Equal(t, domain.StepCompleted, s.step(t, run.ID, "live").Status, "the live wait takes the event")

			s.elapseAll(t, store.TimerEventTimeout)
			s.fire(t, store.TimerEventTimeout)
			old := s.step(t, run.ID, "old")
			assert.Equal(t, end.status, old.Status)
			assert.NotContains(t, string(old.Output), `"n"`, "the step keeps what the operator gave it")
			assert.Equal(t, domain.WfStatusCompleted, s.status(t, run.ID))
		})

		t.Run(name+" a sleep", func(t *testing.T) {
			s := newTimerStack(t)
			run := s.run(t, domain.PipelineStep{StepRef: "old", StepType: domain.PipelineStepTypeSleep, SleepDurationSecs: 3600}, jobStep("next", "old"))
			require.NoError(t, end.move(s, run.ID))
			assert.Zero(t, s.openWaits(t, run.ID))

			s.elapseAll(t, store.TimerSleep)
			s.fire(t, store.TimerSleep)
			assert.Equal(t, end.status, s.step(t, run.ID, "old").Status)
			assert.Equal(t, domain.StepRunning, s.step(t, run.ID, "next").Status)
		})
	}
}

// PIPE-266: a failure that skips the steps after it also ends what they wait for. A step after the failed one waits when
// an operator completed the step between them.
func TestConform_PIPE266_ASkippedDependentClosesItsWaitAndItsApproval(t *testing.T) {
	ctx := context.Background()
	s := newApprovalStack(t)
	first := jobStep("first")
	first.OnFailure = domain.SkipDependents
	ask := approvalStep(600)
	ask.DependsOn = []string{"between"}
	run := s.run(t, first, jobStep("between", "first"), waitStep("event", "paid", "between"), ask,
		jobStep("other"), waitStep("live", "paid", "other"))
	require.NoError(t, s.callback.ForceCompleteStep(ctx, run.ID, "between", nil))
	require.Equal(t, domain.StepWaiting, s.step(t, run.ID, "event").Status)
	require.Equal(t, 1, s.openWaits(t, run.ID), "the step after the completed one waits while the first still runs")

	require.NoError(t, s.endStep(ctx, s.step(t, run.ID, "first"), domain.RunStateFailed, nil))
	assert.Equal(t, domain.StepSkipped, s.step(t, run.ID, "event").Status)
	assert.Zero(t, s.openWaits(t, run.ID))
	assert.Equal(t, domain.StepSkipped, s.step(t, run.ID, "ok").Status)
	row := s.approval(t, run.ID)
	assert.Equal(t, approvals.StateCanceled, row.State)
	assert.Equal(t, approvals.ReasonStepSkipped, row.Reason)
	assert.Equal(t, []string{approvals.ActionRequested, approvals.ActionCanceled}, s.decisions(t))
	require.Error(t, s.approve(t, run.ID), "nobody can answer for a step that was skipped")

	require.NoError(t, s.endStep(ctx, s.step(t, run.ID, "other"), domain.RunStateCompleted, nil))
	s.send(t, "paid", `{"n":1}`)
	s.deliver(t)
	assert.Equal(t, domain.StepCompleted, s.step(t, run.ID, "live").Status, "the live wait takes the event")
}
