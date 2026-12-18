//go:build integration

package store_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

// endedWithCleanups runs a workflow run that registered n cleanups, ends it with move, and returns it.
func endedWithCleanups(t *testing.T, ctx context.Context, q *store.Queries, n int, move store.WorkflowCallMove) lifecycleRun {
	t.Helper()
	run := mustLifecycleRun(t, ctx, newID(), "")
	mustClaimLifecycleRun(t, ctx, &run)
	registerCleanups(t, ctx, q, run, cleanupTrace(t), n)
	endLifecycleCall(t, ctx, q, run, move)
	return run
}

// WFL-147 and WFL-Q19: a run that ends timed_out or dead_letter (not code_changed) gets its cleanups, with a deadline
// of 5 minutes of their own after the lease of the last call that a run_deadline timer enforces. The deadline is fixed: no per-project setting exists.
func TestConform_WFL147_CleanupsRunAfterATimeoutAndAfterADeadLetter(t *testing.T) {
	ctx := context.Background()
	mustClean(t, ctx)
	q := mustStore(t)

	for name, move := range map[string]store.WorkflowCallMove{
		"timed_out":   {To: domain.RunStateTimedOut, Error: "run timeout"},
		"dead_letter": {To: domain.RunStateDeadLetter, Reason: domain.FailureReasonJobError, Error: "attempts used up"},
	} {
		t.Run("WFL-147 "+name, func(t *testing.T) {
			run := endedWithCleanups(t, ctx, q, 2, move)
			assert.Equal(t, move.To, lifecycleState(t, ctx, run.id))
			cleanup, ok := readCleanupOf(t, ctx, run.id)
			require.True(t, ok, "a %s run has its cleanups (WFL-Q19)", name)
			require.NotNil(t, cleanup.deadlineAt)
			var leaseEnd time.Time
			require.NoError(t, testDB.Pool.QueryRow(ctx,
				`SELECT heartbeat_at + lease_duration FROM run_attempts WHERE run_id = $1`, run.id).Scan(&leaseEnd))
			assert.InDelta(t, float64(5*time.Minute), float64(cleanup.deadlineAt.Sub(leaseEnd)), float64(2*time.Second),
				"5 minutes of their own, counted from the end of the lease of the last call")
			var timers int
			require.NoError(t, testDB.Pool.QueryRow(ctx,
				`SELECT count(*) FROM timers WHERE kind = 'run_deadline' AND subject_id = $1`, cleanup.id).Scan(&timers))
			assert.Equal(t, 1, timers, "the deadline sweep ends a cleanup run that runs too long")
		})
	}
}

// WFL-148 and WFL-Q20: a run that ends dead_letter with code_changed gets no cleanup run and no deadline timer.
func TestConform_WFL148_NoCleanupsRunAfterCodeChanged(t *testing.T) {
	ctx := context.Background()
	mustClean(t, ctx)
	q := mustStore(t)
	run := endedWithCleanups(t, ctx, q, 3, store.WorkflowCallMove{
		To: domain.RunStateDeadLetter, Reason: domain.FailureReasonCodeChanged, Error: "code changed",
	})
	assert.Equal(t, domain.RunStateDeadLetter, lifecycleState(t, ctx, run.id))
	_, ok := readCleanupOf(t, ctx, run.id)
	assert.False(t, ok, "no cleanup run is made for a run whose code changed")
	var linked, scheduled int
	require.NoError(t, testDB.Pool.QueryRow(ctx,
		`SELECT count(*) FROM workflow_cleanups WHERE parent_run_id = $1`, run.id).Scan(&linked))
	require.NoError(t, testDB.Pool.QueryRow(ctx,
		`SELECT count(*) FROM runs WHERE project_id = $1 AND state = 'scheduled'`, run.project).Scan(&scheduled))
	assert.Zero(t, linked)
	assert.Zero(t, scheduled, "nothing waits to run the cleanups")
}

// WFL-149 and WFL-Q21: a cleanup run that ends failed (a cleanup used up its tries) leaves the parent in the state it
// ended in. The run stays completed.
func TestConform_WFL149_AFailedCleanupLeavesTheCompletedParentAsItIs(t *testing.T) {
	ctx := context.Background()
	mustClean(t, ctx)
	q := mustStore(t)
	parent := endedWithCleanups(t, ctx, q, 2, store.WorkflowCallMove{To: domain.RunStateCompleted})
	cleanup, ok := readCleanupOf(t, ctx, parent.id)
	require.True(t, ok)
	cleanupRun := lifecycleRun{id: cleanup.id, project: parent.project}
	releaseCleanupRun(t, ctx, &cleanupRun, cleanupTrace(t))

	endLifecycleCall(t, ctx, q, cleanupRun, store.WorkflowCallMove{
		To: domain.RunStateFailed, Reason: domain.FailureReasonNonRetryable, Error: "1 cleanups failed",
		Declared: &domain.DeclaredError{Type: "strait.cleanup_failed", Message: "1 cleanups failed"},
	})
	assert.Equal(t, domain.RunStateFailed, lifecycleState(t, ctx, cleanup.id))
	assert.Equal(t, domain.RunStateCompleted, lifecycleState(t, ctx, parent.id), "the parent keeps its state (WFL-Q21)")
	var steps int
	require.NoError(t, testDB.Pool.QueryRow(ctx,
		`SELECT count(*) FROM workflow_run_steps WHERE run_id = $1 AND kind = 'defer'`, parent.id).Scan(&steps))
	assert.Equal(t, 2, steps, "the journal of the parent is as it was")
}
