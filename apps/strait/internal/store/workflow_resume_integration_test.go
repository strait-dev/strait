//go:build integration

package store_test

import (
	"context"
	"log/slog"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil/tracelog/wftrace"
	"strait/internal/workflows"
)

// A run paused while it slept is resumed to the queue, with its ready event, when its sleep ended while it was
// paused: back in its wait, nothing would ever wake it (specs/workflowcall, NoLostWake). The wait opens and ends
// on the path of the waits (OpenWorkflowWaits and the wait timers), as a run does.
func TestConform_ResumeAfterAWaitEndedWhilePaused(t *testing.T) { // WFL-070, WFL-100
	ctx := context.Background()
	mustClean(t, ctx)
	q := mustStore(t)
	run := mustLifecycleRun(t, ctx, newID(), "")
	rec := callTrace(t)
	mustClaimLifecycleRun(t, ctx, &run)
	rec.do("Claim", nil, claimed(1)...)
	saveLifecycleStep(t, ctx, q, run, store.WorkflowStepWrite{Name: "charge", Type: "run", State: "completed"})
	rec.do("Save", []any{1}, wftrace.Step("1", 1))

	nap := waitStepOf("nap", domain.StepTypeSleep, store.WorkflowWaitSpec{Kind: store.WorkflowWaitSleep, Sleep: time.Hour})
	answer, err := q.OpenWorkflowWaits(ctx, store.WorkflowWaitOpening{
		RunID: run.id, ProjectID: run.project, Attempt: 1, Claim: run.claim, Met: -1, MaxSteps: 1000,
		Steps: []store.WorkflowWaitStep{nap},
	}, nil)
	require.NoError(t, err)
	require.Equal(t, store.WorkflowSaved, answer.Verdict)
	rec.do("OpenWait", []any{1}, wftrace.Set("wait", "open"))
	endLifecycleCall(t, ctx, q, run, store.WorkflowCallMove{To: domain.RunStateWaiting})
	rec.do("Suspend", []any{1}, wftrace.Run("waiting"), wftrace.Set("open", false))

	paused, err := q.PauseWorkflowRun(ctx, run.scope(t), run.id)
	require.NoError(t, err)
	require.Equal(t, domain.RunStatePaused, paused.To)
	rec.do("Pause", nil, wftrace.Run("paused"))

	// The sleep ends while the run is paused: its row is written, and the run stays paused.
	var waitID string
	require.NoError(t, testDB.Pool.QueryRow(ctx, `
		UPDATE workflow_run_waits SET due_at = now() - interval '1 second' WHERE run_id = $1 RETURNING id::text`,
		run.id).Scan(&waitID))
	_, err = workflows.NewWaitTimers(q, nil, slog.Default()).FireTaken(ctx,
		func(context.Context, *store.Queries) ([]store.Timer, error) {
			return []store.Timer{{Kind: store.TimerWorkflowWait, SubjectID: waitID, ProjectID: run.project}}, nil
		})
	require.NoError(t, err)
	assert.Equal(t, domain.RunStatePaused, lifecycleState(t, ctx, run.id), "a paused run is not woken")
	rec.do("Event", nil, wftrace.Set("wait", "resolved"), wftrace.Step("2", 6))

	var announced []string
	control, err := q.ResumeWorkflowRun(ctx, run.scope(t), run.id, store.WorkflowAnnounceFunc(func(_ context.Context, _ store.DBTX, runs []*domain.JobRun) error {
		for _, r := range runs {
			announced = append(announced, r.ID)
		}
		return nil
	}))
	require.NoError(t, err)
	assert.Equal(t, domain.RunStateQueued, control.To, "a run back in a wait that ended would sleep for good")
	assert.Equal(t, []string{run.id}, announced, "the queued run gets its ready event in the resume")
	rec.do("Resume", nil, wftrace.Run("queued"))
	rec.conform()
}
