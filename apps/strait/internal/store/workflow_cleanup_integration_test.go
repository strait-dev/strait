//go:build integration

package store_test

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil/tracelog/wftrace"
)

// cleanupOf is the cleanup run of a parent as the database has it.
type cleanupOf struct {
	id, state, triggeredBy string
	scheduledAt            time.Time
	deadlineAt             *time.Time
	payload                string
	versionID, parentVer   string
}

// readCleanupOf returns the cleanup run of parent, and false when it has none.
func readCleanupOf(t *testing.T, ctx context.Context, parent string) (cleanupOf, bool) {
	t.Helper()
	var c cleanupOf
	rows, err := testDB.Pool.Query(ctx, `
		SELECT c.id::text, c.state, c.triggered_by, c.scheduled_at, c.deadline_at, c.payload::text, c.version_id::text,
			p.version_id::text
		FROM workflow_cleanups l JOIN runs c ON c.id = l.cleanup_run_id JOIN runs p ON p.id = l.parent_run_id
		WHERE l.parent_run_id = $1`, parent)
	require.NoError(t, err)
	defer rows.Close()
	found := rows.Next()
	if found {
		require.NoError(t, rows.Scan(&c.id, &c.state, &c.triggeredBy, &c.scheduledAt, &c.deadlineAt, &c.payload,
			&c.versionID, &c.parentVer))
	}
	require.False(t, rows.Next(), "a parent has one cleanup run")
	require.NoError(t, rows.Err())
	return c, found
}

// registerCleanups saves n step.defer rows of the running run, one save each, and records each as cleanup i+1.
func registerCleanups(t *testing.T, ctx context.Context, q *store.Queries, run lifecycleRun, rec *wfTrace, n int) []uuid.UUID {
	t.Helper()
	keys := make([]uuid.UUID, n)
	reg := make([]any, 0, n)
	for i := range keys {
		keys[i] = uuid.New()
		answer := saveLifecycleStep(t, ctx, q, run, store.WorkflowStepWrite{
			Key: keys[i], Name: "release", Counter: i, Type: string(domain.StepTypeDefer), State: "completed",
		})
		require.Equal(t, store.WorkflowSaved, answer.Verdict)
		reg = append(reg, i+1)
		rec.do("Register", []any{i + 1}, wftrace.Set("reg", append([]any(nil), reg...)))
	}
	return keys
}

// releaseCleanupRun makes the scheduled cleanup run of a parent queued and claims it, as the sweep of due runs and a
// queue would.
func releaseCleanupRun(t *testing.T, ctx context.Context, cleanup *lifecycleRun, rec *wfTrace) {
	t.Helper()
	_, err := testDB.Pool.Exec(ctx, `UPDATE runs SET state = 'queued' WHERE id = $1 AND state = 'scheduled'`, cleanup.id)
	require.NoError(t, err)
	rec.do("Release", nil, wftrace.Set("clean", "queued"))
	mustClaimLifecycleRun(t, ctx, cleanup)
	rec.do("Claim", nil, wftrace.Set("clean", "running"))
}

func deferOrders(t *testing.T, ctx context.Context, runID string) map[uuid.UUID]int {
	t.Helper()
	rows, err := testDB.Pool.Query(ctx, `SELECT step_key, defer_order FROM workflow_run_steps WHERE run_id = $1 AND kind = 'defer'`, runID)
	require.NoError(t, err)
	defer rows.Close()
	out := map[uuid.UUID]int{}
	for rows.Next() {
		var (
			key   uuid.UUID
			order int
		)
		require.NoError(t, rows.Scan(&key, &order))
		out[key] = order
	}
	require.NoError(t, rows.Err())
	return out
}

func TestConform_WorkflowCleanupsAfterTheRunCompletes(t *testing.T) { // WFL-144
	ctx := context.Background()
	mustClean(t, ctx)
	q := mustStore(t)
	run := mustLifecycleRun(t, ctx, newID(), "")
	mustClaimLifecycleRun(t, ctx, &run)
	rec := cleanupTrace(t)
	keys := registerCleanups(t, ctx, q, run, rec, 3)

	orders := deferOrders(t, ctx, run.id)
	assert.Equal(t, []int{1, 2, 3}, []int{orders[keys[0]], orders[keys[1]], orders[keys[2]]},
		"the cleanups run from 3 down to 1, by the order of registration")
	_, open := readCleanupOf(t, ctx, run.id)
	assert.False(t, open, "no cleanup runs while the run is open")

	endLifecycleCall(t, ctx, q, run, store.WorkflowCallMove{To: domain.RunStateCompleted, Result: []byte(`{"ok":true}`)})
	assert.Equal(t, domain.RunStateCompleted, lifecycleState(t, ctx, run.id))
	cleanup, ok := readCleanupOf(t, ctx, run.id)
	require.True(t, ok, "the end creates the cleanup run in its transaction")
	rec.do("Complete", nil, wftrace.Run("completed"), wftrace.Set("open", false), wftrace.Set("clean", "scheduled"))
	assert.Equal(t, "scheduled", cleanup.state)
	assert.Equal(t, store.WorkflowCleanupTrigger, cleanup.triggeredBy)
	assert.Equal(t, cleanup.parentVer, cleanup.versionID, "the cleanup run runs the code version of its parent")
	assert.JSONEq(t, `{"order":1}`, cleanup.payload, "with the input of its parent")
	assert.False(t, cleanup.scheduledAt.After(time.Now()), "the call that completed the run is over, so the cleanups are due")

	parent, err := q.GetWorkflowCleanupParent(ctx, run.scope(t), cleanup.id)
	require.NoError(t, err)
	assert.Equal(t, run.id, parent.RunID)
	assert.Equal(t, "idem-"+run.id, parent.IdempotencyKey, "each cleanup keeps the key of its defer row")
	rec.conform()
}

func TestConform_WorkflowCleanupsAfterTheRunFails(t *testing.T) { // WFL-145, WFL-150
	ctx := context.Background()
	mustClean(t, ctx)
	q := mustStore(t)
	run := mustLifecycleRun(t, ctx, newID(), "")
	mustClaimLifecycleRun(t, ctx, &run)
	rec := cleanupTrace(t)
	registerCleanups(t, ctx, q, run, rec, 2)

	endLifecycleCall(t, ctx, q, run, store.WorkflowCallMove{
		To: domain.RunStateFailed, Reason: domain.FailureReasonNonRetryable, Error: "card declined",
	})
	cleanup, ok := readCleanupOf(t, ctx, run.id)
	require.True(t, ok)
	rec.do("Complete", nil, wftrace.Run("completed"), wftrace.Set("open", false), wftrace.Set("clean", "scheduled"))

	// The cleanup run fails in its turn; the parent keeps its own end and reason. The model ends a cleanup run
	// completed after a cleanup used up its tries (GoOn), so the recording stops at its claim.
	cleanupRun := lifecycleRun{id: cleanup.id, project: run.project}
	releaseCleanupRun(t, ctx, &cleanupRun, rec)
	rec.conform()
	endLifecycleCall(t, ctx, q, cleanupRun, store.WorkflowCallMove{
		To: domain.RunStateFailed, Reason: domain.FailureReasonNonRetryable, Error: "a cleanup used up its tries",
	})
	var state, reason, message string
	require.NoError(t, testDB.Pool.QueryRow(ctx, `SELECT state, failure_reason, error FROM runs WHERE id = $1`, run.id).
		Scan(&state, &reason, &message))
	assert.Equal(t, "failed", state)
	assert.Equal(t, string(domain.FailureReasonNonRetryable), reason)
	assert.Equal(t, "card declined", message, "the failure reason is unchanged by the cleanups")
	_, nested := readCleanupOf(t, ctx, cleanup.id)
	assert.False(t, nested, "a cleanup run has no cleanup run")
}

func TestConform_WorkflowCleanupsAfterACancel(t *testing.T) { // WFL-146, WFL-152
	ctx := context.Background()
	q := mustStore(t)

	t.Run("during a call the cleanups wait for its lease", func(t *testing.T) {
		mustClean(t, ctx)
		run := mustLifecycleRun(t, ctx, newID(), "")
		mustClaimLifecycleRun(t, ctx, &run)
		rec := cleanupTrace(t)
		registerCleanups(t, ctx, q, run, rec, 2)

		_, err := q.CancelWorkflowRun(ctx, run.scope(t), run.id, "", time.Now())
		require.NoError(t, err)
		assert.Equal(t, domain.RunStateCanceled, lifecycleState(t, ctx, run.id), "canceled at once")
		cleanup, ok := readCleanupOf(t, ctx, run.id)
		require.True(t, ok)
		assert.True(t, cleanup.scheduledAt.After(time.Now().Add(50*time.Minute)), "not beside the call that may still run")
		rec.do("Cancel", nil, wftrace.Run("canceled"), wftrace.Set("clean", "scheduled"))

		// The canceled call ends; its end makes the cleanup run due.
		move := endLifecycleCall(t, ctx, q, run, store.WorkflowCallMove{To: domain.RunStateCompleted})
		assert.Empty(t, move.To, "a canceled run never moves again")
		cleanup, _ = readCleanupOf(t, ctx, run.id)
		assert.False(t, cleanup.scheduledAt.After(time.Now()))
		rec.do("Report", nil, wftrace.Set("open", false))
		cleanupRun := lifecycleRun{id: cleanup.id, project: run.project}
		releaseCleanupRun(t, ctx, &cleanupRun, rec)
		rec.conform()
	})

	t.Run("while it waits the cleanups are due at once", func(t *testing.T) {
		mustClean(t, ctx)
		run := mustLifecycleRun(t, ctx, newID(), "")
		mustClaimLifecycleRun(t, ctx, &run)
		// The model has no run asleep between calls, so this recording leaves the call out.
		rec := newWFTrace(t, workflowCleanupModel, wftrace.Run("running"), wftrace.Set("reg", []any{}),
			wftrace.Set("clean", "none"))
		registerCleanups(t, ctx, q, run, rec, 2)
		saveLifecycleStep(t, ctx, q, run, store.WorkflowStepWrite{Name: "nap", Type: "sleep", State: "waiting"})
		endLifecycleCall(t, ctx, q, run, store.WorkflowCallMove{To: domain.RunStateWaiting})

		_, err := q.CancelWorkflowRun(ctx, run.scope(t), run.id, "", time.Now())
		require.NoError(t, err)
		cleanup, ok := readCleanupOf(t, ctx, run.id)
		require.True(t, ok, "cleanups run even though the run was asleep")
		assert.False(t, cleanup.scheduledAt.After(time.Now()))
		rec.do("Cancel", nil, wftrace.Run("canceled"), wftrace.Set("clean", "scheduled"))
		cleanupRun := lifecycleRun{id: cleanup.id, project: run.project}
		releaseCleanupRun(t, ctx, &cleanupRun, rec)
		rec.conform()
	})
}

func TestConform_WorkflowCleanupsAfterATimeout(t *testing.T) { // WFL-147
	ctx := context.Background()
	mustClean(t, ctx)
	q := mustStore(t)
	run := mustLifecycleRun(t, ctx, newID(), "")
	mustClaimLifecycleRun(t, ctx, &run)
	rec := cleanupTrace(t)
	registerCleanups(t, ctx, q, run, rec, 1)

	require.NoError(t, q.UpdateRunStatus(ctx, run.id, domain.RunStateRunning, domain.RunStateTimedOut, map[string]any{
		"finished_at": time.Now(), "error": "run timeout",
	}))
	cleanup, ok := readCleanupOf(t, ctx, run.id)
	require.True(t, ok, "a timed out run gets its cleanups (WFL-Q19)")
	rec.do("Cancel", nil, wftrace.Run("canceled"), wftrace.Set("clean", "scheduled"))
	rec.conform()
	require.NotNil(t, cleanup.deadlineAt)
	assert.Equal(t, 5*time.Minute, cleanup.deadlineAt.Sub(cleanup.scheduledAt), "with a deadline of its own")
	var timers int
	require.NoError(t, testDB.Pool.QueryRow(ctx,
		`SELECT count(*) FROM timers WHERE kind = 'run_deadline' AND subject_id = $1`, cleanup.id).Scan(&timers))
	assert.Equal(t, 1, timers, "the deadline sweep ends a cleanup run that runs too long")
}

func TestConform_WorkflowNoCleanupsAfterCodeChanged(t *testing.T) { // WFL-148
	ctx := context.Background()
	mustClean(t, ctx)
	q := mustStore(t)
	run := mustLifecycleRun(t, ctx, newID(), "")
	mustClaimLifecycleRun(t, ctx, &run)
	rec := cleanupTrace(t)
	registerCleanups(t, ctx, q, run, rec, 2)

	endLifecycleCall(t, ctx, q, run, store.WorkflowCallMove{
		To: domain.RunStateDeadLetter, Reason: domain.FailureReasonCodeChanged, Error: "code changed",
	})
	_, ok := readCleanupOf(t, ctx, run.id)
	assert.False(t, ok, "cleanup code may no longer match the journal (WFL-Q20)")
	rec.do("CodeChanged", nil, wftrace.Run("dead_letter"), wftrace.Set("open", false))
	rec.conform()
}

func TestConform_WorkflowNoCleanupForAnUnreachedDefer(t *testing.T) { // WFL-153, WFL-155
	ctx := context.Background()
	mustClean(t, ctx)
	q := mustStore(t)
	run := mustLifecycleRun(t, ctx, newID(), "")
	mustClaimLifecycleRun(t, ctx, &run)
	rec := cleanupTrace(t)
	saveLifecycleStep(t, ctx, q, run, store.WorkflowStepWrite{Name: "charge", Type: "run", State: "completed"})
	rec.see()

	endLifecycleCall(t, ctx, q, run, store.WorkflowCallMove{To: domain.RunStateCompleted})
	_, ok := readCleanupOf(t, ctx, run.id)
	assert.False(t, ok, "a run whose code never reached step.defer has no cleanup run")
	rec.do("Complete", nil, wftrace.Run("completed"), wftrace.Set("open", false))
	rec.conform()
}

func TestConform_WorkflowDeferIsSavedOnce(t *testing.T) { // WFL-154, WFL-151
	ctx := context.Background()
	mustClean(t, ctx)
	q := mustStore(t)
	run := mustLifecycleRun(t, ctx, newID(), "")
	mustClaimLifecycleRun(t, ctx, &run)
	rec := cleanupTrace(t)
	keys := registerCleanups(t, ctx, q, run, rec, 2)

	// The call dies; the next claim replays the function and saves the same defer again. The model follows the last
	// call of the run, so the recording sees no change.
	_, err := testDB.Pool.Exec(ctx, `UPDATE runs SET state = 'queued' WHERE id = $1`, run.id)
	require.NoError(t, err)
	mustClaimLifecycleRun(t, ctx, &run)
	again := saveLifecycleStep(t, ctx, q, run, store.WorkflowStepWrite{
		Key: keys[0], Name: "release", Type: string(domain.StepTypeDefer), State: "completed",
	})
	require.Equal(t, store.WorkflowSaved, again.Verdict)
	require.Len(t, again.Steps, 1)
	assert.False(t, again.Steps[0].Fresh, "the replay does not register the cleanup again")
	orders := deferOrders(t, ctx, run.id)
	assert.Len(t, orders, 2)
	assert.Equal(t, 1, orders[keys[0]], "and its place does not change")
	_, ok := readCleanupOf(t, ctx, run.id)
	assert.False(t, ok, "and the cleanups do not run early")
	rec.see()

	// A cleanup that finished is saved in the journal of the cleanup run, and a later claim gets it back without
	// running it again: the one under way at a kill runs again with the same key.
	endLifecycleCall(t, ctx, q, run, store.WorkflowCallMove{To: domain.RunStateCompleted})
	cleanup, ok := readCleanupOf(t, ctx, run.id)
	require.True(t, ok)
	rec.do("Complete", nil, wftrace.Run("completed"), wftrace.Set("open", false), wftrace.Set("clean", "scheduled"))
	cleanupRun := lifecycleRun{id: cleanup.id, project: run.project}
	releaseCleanupRun(t, ctx, &cleanupRun, rec)
	finished := saveLifecycleStep(t, ctx, q, cleanupRun, store.WorkflowStepWrite{
		Key: keys[1], Name: "release", Counter: 1, Type: string(domain.StepTypeCleanup), State: "completed",
	})
	require.True(t, finished.Steps[0].Fresh)
	rec.do("EndOne", []any{true}, wftrace.Set("over", []any{2}))
	_, err = testDB.Pool.Exec(ctx, `UPDATE runs SET state = 'queued' WHERE id = $1`, cleanup.id)
	require.NoError(t, err)
	rec.do("CrashClean", nil, wftrace.Set("clean", "queued"))
	mustClaimLifecycleRun(t, ctx, &cleanupRun)
	rec.do("Claim", nil, wftrace.Set("clean", "running"))
	replayed := saveLifecycleStep(t, ctx, q, cleanupRun, store.WorkflowStepWrite{
		Key: keys[1], Name: "release", Counter: 1, Type: string(domain.StepTypeCleanup), State: "completed",
	})
	assert.False(t, replayed.Steps[0].Fresh, "cleanup 2 is not repeated")
	rec.see()
	next := saveLifecycleStep(t, ctx, q, cleanupRun, store.WorkflowStepWrite{
		Key: keys[0], Name: "release", Type: string(domain.StepTypeCleanup), State: "completed",
	})
	assert.True(t, next.Steps[0].Fresh, "cleanup 1 runs after")
	rec.do("EndOne", []any{true}, wftrace.Set("over", []any{1, 2}))
	rec.conform()
}

func TestConform_WorkflowDeferOrderAcrossBranches(t *testing.T) { // WFL-156
	ctx := context.Background()
	mustClean(t, ctx)
	q := mustStore(t)
	run := mustLifecycleRun(t, ctx, newID(), "")
	mustClaimLifecycleRun(t, ctx, &run)
	rec := cleanupTrace(t)
	first, second, third := uuid.New(), uuid.New(), uuid.New()
	saveLifecycleStep(t, ctx, q, run, store.WorkflowStepWrite{Key: first, Name: "open", Type: "defer", State: "completed"})
	rec.do("Register", []any{1}, wftrace.Set("reg", []any{1}))

	// Two branches of a step.all register at once, in one group commit: all rows have the same now().
	answers, err := q.SaveWorkflowSteps(ctx, []store.WorkflowSave{
		{
			RunID: run.id, ProjectID: run.project, Attempt: 1, Claim: run.claim, Met: -1, MaxSteps: 1000,
			Steps: []store.WorkflowStepWrite{{Key: second, Branch: "all:0:a", Name: "close", Type: "defer", State: "completed", Attempt: 1}},
		},
		{
			RunID: run.id, ProjectID: run.project, Attempt: 1, Claim: run.claim, Met: -1, MaxSteps: 1000,
			Steps: []store.WorkflowStepWrite{{Key: third, Branch: "all:0:b", Name: "close", Type: "defer", State: "completed", Attempt: 1}},
		},
	})
	require.NoError(t, err)
	for _, a := range answers {
		require.Equal(t, store.WorkflowSaved, a.Verdict)
	}
	orders := deferOrders(t, ctx, run.id)
	assert.Equal(t, 1, orders[first])
	assert.ElementsMatch(t, []int{2, 3}, []int{orders[second], orders[third]},
		"the branches join the run's order after the cleanup registered before them")
	// The two branches committed together, in an order the test does not know.
	rec.see(wftrace.Set("reg", []any{1, 2, 3}))
	rec.conform()
}

func TestConform_WorkflowOneCleanupRunForEachParent(t *testing.T) {
	ctx := context.Background()
	mustClean(t, ctx)
	q := mustStore(t)
	run := mustLifecycleRun(t, ctx, newID(), "")
	mustClaimLifecycleRun(t, ctx, &run)
	rec := cleanupTrace(t)
	registerCleanups(t, ctx, q, run, rec, 1)
	endLifecycleCall(t, ctx, q, run, store.WorkflowCallMove{To: domain.RunStateCompleted})
	cleanup, ok := readCleanupOf(t, ctx, run.id)
	require.True(t, ok)
	rec.do("Complete", nil, wftrace.Run("completed"), wftrace.Set("open", false), wftrace.Set("clean", "scheduled"))

	_, err := testDB.Pool.Exec(ctx, `
		INSERT INTO workflow_cleanups (parent_run_id, cleanup_run_id, project_id) VALUES ($1, $2, $3)`,
		run.id, newID(), run.project)
	require.Error(t, err, "the key on the parent refuses a second cleanup run")
	_, err = q.GetWorkflowCleanupParent(ctx, run.scope(t), run.id)
	require.ErrorIs(t, err, store.ErrRunNotFound, "a run that is not a cleanup run has no parent")
	of, err := q.GetWorkflowCleanupOf(ctx, run.scope(t), run.id)
	require.NoError(t, err)
	assert.Equal(t, cleanup.id, of.RunID, "the ended run shows its cleanup run")
	rec.see()
	rec.conform()
}
