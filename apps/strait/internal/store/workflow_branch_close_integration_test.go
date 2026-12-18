//go:build integration

package store_test

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil/tracelog/wftrace"
	"strait/internal/workflows"
)

// invokeInBranch opens an invoke of the job of the database inside branch a of the race "first", and returns its
// wait and the child it fixed.
func (w *workflowWaits) invokeInBranch(t *testing.T, run string) (waitID, child string, key uuid.UUID) {
	t.Helper()
	step := waitStepOf("mail", domain.StepTypeInvoke, store.WorkflowWaitSpec{
		Kind: store.WorkflowWaitInvoke, Invoke: &store.WorkflowInvokeTarget{Kind: store.InvokeJob, Slug: w.jobSlug},
	})
	step.Branch = "first:0:a"
	step.Key = domain.StepKey(step.Branch, step.Name, 0)
	answer := w.open(t, run, 0, step)
	require.Equal(t, store.WorkflowSaved, answer.Verdict)
	require.Equal(t, store.StepStateWaiting, answer.Steps[0].State)
	child = answer.Steps[0].ChildRunID
	require.NotEmpty(t, child)
	require.NoError(t, w.Pool.QueryRow(t.Context(),
		`SELECT id::text FROM workflow_run_waits WHERE run_id = $1 AND child_run_id = $2`, run, child).Scan(&waitID))
	return waitID, child, step.Key
}

// saveRace saves the race "first" of the run as won by branch b, through the save of a call.
func (w *workflowWaits) saveRace(t *testing.T, run string) {
	t.Helper()
	answers, err := w.q.SaveWorkflowSteps(t.Context(), []store.WorkflowSave{{
		RunID: run, ProjectID: w.project, Attempt: 1, Claim: 1, Met: -1, MaxSteps: 1000,
		Steps: []store.WorkflowStepWrite{{
			Key: domain.StepKey("", "first", 0), Name: "first", Type: "race", State: store.StepStateCompleted,
			Attempt: 1, DecidedBy: "b", Result: json.RawMessage(`"b"`),
		}},
	}})
	require.NoError(t, err)
	require.Equal(t, store.WorkflowSaved, answers[0].Verdict)
	require.True(t, answers[0].Steps[0].Fresh)
}

func (w *workflowWaits) startChild(t *testing.T, waitID string) store.WorkflowChildStart {
	t.Helper()
	var start store.WorkflowChildStart
	require.NoError(t, w.q.RunInTx(store.PlatformContext(t.Context(), store.PlatformScheduler),
		func(ctx context.Context, tx *store.Queries) error {
			var err error
			start, err = tx.StartWorkflowChild(ctx, waitID, nil)
			return err
		}))
	return start
}

// fireChildCancels fires the workflow_cancel_children timer of the run as its owner does, and returns the state of
// child after it.
func (w *workflowWaits) fireChildCancels(t *testing.T, run, child string) domain.RunStateName {
	t.Helper()
	_, err := workflows.NewChildCancels(w.q, nil).FireTaken(t.Context(),
		func(context.Context, *store.Queries) ([]store.Timer, error) {
			return []store.Timer{{Kind: store.TimerWorkflowCancelChildren, SubjectID: run, ProjectID: w.project}}, nil
		})
	require.NoError(t, err)
	var state string
	require.NoError(t, w.Pool.QueryRow(t.Context(), `SELECT state FROM runs WHERE id = $1`, child).Scan(&state))
	return domain.RunStateName(state)
}

func (w *workflowWaits) cancelTimers(t *testing.T, run string) int {
	t.Helper()
	var n int
	require.NoError(t, w.Pool.QueryRow(t.Context(),
		`SELECT count(*) FROM timers WHERE kind = 'workflow_cancel_children' AND subject_id = $1`, run).Scan(&n))
	return n
}

// The save that decides a race closes the invoke of a branch that lost in its own statement: the journal row
// fails, the wait closes, and the cancel of the child is asked for, so the child does not run on until the
// parent next resolves a wait. Recorded against specs/workflowwait with the wait in a branch of a race: the save
// is its Lose, and the timer that cancels the child its CancelFire.
func TestConform_TheSaveThatDecidesARaceCancelsTheChildOfALostBranch(t *testing.T) {
	w := newWorkflowWaits(t)

	t.Run("a child that started is named for its cancel in the transaction of the save", func(t *testing.T) {
		shape := waitShape{kind: []string{"child"}, dur: []string{"Never"}, after: []string{"{}"}, raced: "{1}"}
		rec := shape.recorder()
		run := w.runningWorkflow(t)
		record(t, rec, "Create", nil, wftrace.Set("created", true), wftrace.Set("lost", []any{}))
		record(t, rec, "Claim", nil, wftrace.Run("running"))
		waitID, child, key := w.invokeInBranch(t, run)
		record(t, rec, "OpenCommit", nil, wftrace.Wait("1", "open"))
		require.True(t, w.startChild(t, waitID).Started)
		record(t, rec, "StartKid", []any{1}, wftrace.SetKey("kids", "1", 1), wftrace.SetKey("child", "1", "running"))
		require.Zero(t, w.cancelTimers(t, run))

		w.saveRace(t, run)
		record(t, rec, "Lose", []any{1}, wftrace.Set("lost", []any{1}), wftrace.Wait("1", "closed"),
			wftrace.Set("asked", true))

		rows := w.waitRows(t, run)
		require.Len(t, rows, 1)
		assert.Equal(t, store.WorkflowWaitCanceled, rows[0].State, "the wait closes with the save")
		var state string
		require.NoError(t, w.Pool.QueryRow(t.Context(),
			`SELECT state FROM workflow_run_steps WHERE run_id = $1 AND step_key = $2`, run, key).Scan(&state))
		assert.Equal(t, store.StepStateFailed, state)
		assert.Equal(t, 1, w.cancelTimers(t, run), "the cancel of the child is asked for in the same statement")
		children, err := w.q.LockWorkflowChildrenToCancel(t.Context(), []string{run})
		require.NoError(t, err)
		require.Len(t, children, 1)
		assert.Equal(t, child, children[0].RunID)
		assert.Equal(t, domain.RunStateCanceled, w.fireChildCancels(t, run, child), "the timer cancels the child")
		record(t, rec, "CancelFire", []any{1}, wftrace.SetKey("child", "1", "canceled"))
		shape.conform(t, rec)
	})

	t.Run("a child that has not started never starts", func(t *testing.T) {
		shape := waitShape{kind: []string{"child"}, dur: []string{"Never"}, after: []string{"{}"}, raced: "{1}"}
		rec := shape.recorder()
		run := w.runningWorkflow(t)
		record(t, rec, "Create", nil, wftrace.Set("created", true), wftrace.Set("lost", []any{}))
		record(t, rec, "Claim", nil, wftrace.Run("running"))
		waitID, child, _ := w.invokeInBranch(t, run)
		record(t, rec, "OpenCommit", nil, wftrace.Wait("1", "open"))

		w.saveRace(t, run)
		record(t, rec, "Lose", []any{1}, wftrace.Set("lost", []any{1}), wftrace.Wait("1", "closed"),
			wftrace.Set("asked", true))

		start := w.startChild(t, waitID)
		assert.False(t, start.Started, "the wait closed before its child started")
		var exists bool
		require.NoError(t, w.Pool.QueryRow(t.Context(), `SELECT EXISTS (SELECT 1 FROM runs WHERE id = $1)`, child).Scan(&exists))
		assert.False(t, exists)
		children, err := w.q.LockWorkflowChildrenToCancel(t.Context(), []string{run})
		require.NoError(t, err)
		assert.Empty(t, children)
		require.NoError(t, rec.See())
		shape.conform(t, rec)
	})
}
