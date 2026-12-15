//go:build integration

package store_test

import (
	"context"
	"testing"
	"time"

	"github.com/samber/lo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil/tracelog/wftrace"
	"strait/internal/workflows"
)

// expireLifecycleLease makes the lease of the run's open attempt run out, as a call that stopped answering leaves it.
func expireLifecycleLease(t *testing.T, ctx context.Context, run lifecycleRun) {
	t.Helper()
	_, err := testDB.Pool.Exec(ctx, `
		UPDATE run_attempts SET heartbeat_at = now() - interval '2 hours'
		WHERE run_id = $1 AND outcome IS NULL`, run.id)
	require.NoError(t, err)
}

// The job reaper ends a stale run by the rules of its job. A workflow run has no job, so it would go to the dead
// letter queue at once and drop a pause request (specs/workflowcall, PauseNotLost): its lease is the workflow
// sweep's.
func TestStaleWorkflowRunIsNotAJobRun(t *testing.T) {
	ctx := context.Background()
	mustClean(t, ctx)
	q := mustStore(t)
	run := mustLifecycleRun(t, ctx, newID(), "")
	mustClaimLifecycleRun(t, ctx, &run)
	_, err := q.PauseWorkflowRun(ctx, run.scope(t), run.id)
	require.NoError(t, err)
	expireLifecycleLease(t, ctx, run)

	stale, err := q.ListStaleRuns(ctx, time.Minute)
	require.NoError(t, err)
	for i := range stale {
		assert.NotEqual(t, run.id, stale[i].ID, "the job reaper does not judge a workflow run")
	}
	assert.Equal(t, domain.RunStateRunning, lifecycleState(t, ctx, run.id))
}

// sweepLifecycleLeases runs one pass of the sweep of workflow calls, as the reaper does, and returns how many runs
// it moved.
func sweepLifecycleLeases(t *testing.T, ctx context.Context, q *store.Queries) int {
	t.Helper()
	moved, err := workflows.NewLeaseSweep(q).SweepWorkflowLeases(ctx, time.Hour)
	require.NoError(t, err)
	return moved
}

func lifecycleAttempt(t *testing.T, ctx context.Context, runID string) (attempt int, due *time.Time) {
	t.Helper()
	require.NoError(t, testDB.Pool.QueryRow(ctx, `SELECT attempt, next_retry_at FROM runs WHERE id = $1`, runID).
		Scan(&attempt, &due))
	return attempt, due
}

// The lease sweep of workflow calls, recorded for specs/workflowcall (LeaseOut, rules 4 and 5).
func TestConform_WorkflowLeaseSweep(t *testing.T) {
	ctx := context.Background()
	mustClean(t, ctx)
	q := mustStore(t)

	t.Run("WFL-099 a pause request outlives a call whose lease ran out: the sweep pauses the run", func(t *testing.T) {
		run := mustLifecycleRun(t, ctx, newID(), "")
		rec := callTrace(t)
		mustClaimLifecycleRun(t, ctx, &run)
		rec.do("Claim", nil, claimed(1)...)
		control, err := q.PauseWorkflowRun(ctx, run.scope(t), run.id)
		require.NoError(t, err)
		require.True(t, control.PauseRequested)
		rec.do("Pause", nil, wftrace.Run("paused"))

		expireLifecycleLease(t, ctx, run)
		assert.Equal(t, 1, sweepLifecycleLeases(t, ctx, q))
		rec.do("LeaseOut", nil, wftrace.Set("open", false))
		assert.Equal(t, domain.RunStatePaused, lifecycleState(t, ctx, run.id))
		attempt, due := lifecycleAttempt(t, ctx, run.id)
		assert.Equal(t, 1, attempt, "a pause is not a failed call")
		assert.Nil(t, due)

		late := saveLifecycleStep(t, ctx, q, run, store.WorkflowStepWrite{Name: "charge", Type: "run", State: "completed"})
		assert.Equal(t, store.WorkflowClaimLost, late.Verdict, "the call that lost its lease saves nothing")
		rec.see()

		resumed, err := q.ResumeWorkflowRun(ctx, run.scope(t), run.id, nil)
		require.NoError(t, err)
		assert.Equal(t, domain.RunStateQueued, resumed.To, "only a person ends the pause")
		rec.do("Resume", nil, wftrace.Run("queued"))
		rec.conform()
	})

	t.Run("a lost lease without a pause request queues the run as an empty call", func(t *testing.T) {
		run := mustLifecycleRun(t, ctx, newID(), "")
		rec := callTrace(t)
		mustClaimLifecycleRun(t, ctx, &run)
		rec.do("Claim", nil, claimed(1)...)

		expireLifecycleLease(t, ctx, run)
		assert.Equal(t, 1, sweepLifecycleLeases(t, ctx, q))
		rec.do("LeaseOut", nil, wftrace.Run("queued"), wftrace.Set("open", false))
		assert.Equal(t, domain.RunStateQueued, lifecycleState(t, ctx, run.id))
		attempt, due := lifecycleAttempt(t, ctx, run.id)
		assert.Equal(t, 2, attempt, "a call that saved nothing counts against the run")
		assert.NotNil(t, due, "the next call waits for the retry policy")
		rec.conform()
	})

	t.Run("a call that saved a step goes on with the same attempt", func(t *testing.T) {
		run := mustLifecycleRun(t, ctx, newID(), "")
		rec := callTrace(t)
		mustClaimLifecycleRun(t, ctx, &run)
		rec.do("Claim", nil, claimed(1)...)
		answer := saveLifecycleStep(t, ctx, q, run, store.WorkflowStepWrite{Name: "charge", Type: "run", State: "completed"})
		require.Equal(t, store.WorkflowSaved, answer.Verdict)
		rec.do("Save", []any{1}, wftrace.Step("1", 1))

		expireLifecycleLease(t, ctx, run)
		assert.Equal(t, 1, sweepLifecycleLeases(t, ctx, q))
		rec.do("LeaseOut", nil, wftrace.Run("queued"), wftrace.Set("open", false))
		attempt, due := lifecycleAttempt(t, ctx, run.id)
		assert.Equal(t, 1, attempt, "a call that made progress is not an empty one")
		assert.Nil(t, due)
		rec.conform()
	})

	t.Run("a call whose lease has not run out is left alone", func(t *testing.T) {
		run := mustLifecycleRun(t, ctx, newID(), "")
		rec := callTrace(t)
		mustClaimLifecycleRun(t, ctx, &run)
		rec.do("Claim", nil, claimed(1)...)
		assert.Zero(t, sweepLifecycleLeases(t, ctx, q))
		rec.see()
		assert.Equal(t, domain.RunStateRunning, lifecycleState(t, ctx, run.id))
		rec.conform()
	})

	t.Run("a call is judged by its own lease, not by the stale threshold", func(t *testing.T) {
		run := mustLifecycleRun(t, ctx, newID(), "")
		rec := callTrace(t)
		mustClaimLifecycleRun(t, ctx, &run)
		rec.do("Claim", nil, claimed(1)...)
		// The claim gave the attempt a lease of one hour; its heartbeat is two minutes old, past a threshold of one.
		_, err := testDB.Pool.Exec(ctx, `
			UPDATE run_attempts SET heartbeat_at = now() - interval '2 minutes'
			WHERE run_id = $1 AND outcome IS NULL`, run.id)
		require.NoError(t, err)

		moved, err := workflows.NewLeaseSweep(q).SweepWorkflowLeases(ctx, time.Minute)
		require.NoError(t, err)
		assert.Zero(t, moved, "the lease of the call has not run out")
		rec.see()
		assert.Equal(t, domain.RunStateRunning, lifecycleState(t, ctx, run.id))
		rec.conform()
	})

	t.Run("an attempt without a lease is judged by the stale threshold", func(t *testing.T) {
		run := mustLifecycleRun(t, ctx, newID(), "")
		rec := callTrace(t)
		mustClaimLifecycleRun(t, ctx, &run)
		rec.do("Claim", nil, claimed(1)...)
		_, err := testDB.Pool.Exec(ctx, `
			UPDATE run_attempts SET lease_duration = NULL, heartbeat_at = now() - interval '2 minutes'
			WHERE run_id = $1 AND outcome IS NULL`, run.id)
		require.NoError(t, err)

		moved, err := workflows.NewLeaseSweep(q).SweepWorkflowLeases(ctx, time.Minute)
		require.NoError(t, err)
		assert.Equal(t, 1, moved)
		rec.do("LeaseOut", nil, wftrace.Run("queued"), wftrace.Set("open", false))
		assert.Equal(t, domain.RunStateQueued, lifecycleState(t, ctx, run.id))
		rec.conform()
	})

	t.Run("a call that renews its lease after the list is left alone", func(t *testing.T) {
		run := mustLifecycleRun(t, ctx, newID(), "")
		mustClaimLifecycleRun(t, ctx, &run)
		expireLifecycleLease(t, ctx, run)
		calls, err := q.ListStaleWorkflowCalls(ctx, time.Hour)
		require.NoError(t, err)
		stale := lo.Filter(calls, func(c store.StaleWorkflowCall, _ int) bool { return c.RunID == run.id })
		require.Len(t, stale, 1)

		_, err = testDB.Pool.Exec(ctx, `UPDATE run_attempts SET heartbeat_at = now() WHERE run_id = $1`, run.id)
		require.NoError(t, err)
		move, err := q.EndStaleWorkflowCall(ctx, run.scope(t), stale[0], time.Hour,
			func(store.WorkflowCallState) store.WorkflowCallMove {
				return store.WorkflowCallMove{To: domain.RunStateQueued}
			})
		require.NoError(t, err)
		assert.Empty(t, move.To)
		assert.Equal(t, domain.RunStateRunning, lifecycleState(t, ctx, run.id))
	})
}

// The generic run routes read the kind of a run to refuse a workflow run; a run of another project is not found.
func TestIsWorkflowRun(t *testing.T) {
	ctx := context.Background()
	mustClean(t, ctx)
	q := mustStore(t)
	run := mustLifecycleRun(t, ctx, newID(), "")

	workflow, err := q.IsWorkflowRun(ctx, run.scope(t), run.id)
	require.NoError(t, err)
	assert.True(t, workflow)

	other, err := store.NewProjectScope(newID())
	require.NoError(t, err)
	_, err = q.IsWorkflowRun(ctx, other, run.id)
	require.ErrorIs(t, err, store.ErrRunNotFound)
}
