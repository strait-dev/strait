//go:build integration

package store_test

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil/tasks"
	"strait/internal/testutil/tracelog"
	"strait/internal/testutil/tracelog/wftrace"
)

// openAs opens the wait of step "two" of the journal model under the claim, with met.
func (j *journalDB) openAs(t *testing.T, run string, claim int64, met int) store.WorkflowSaveAnswer {
	t.Helper()
	answer, err := j.q.OpenWorkflowWaits(t.Context(), store.WorkflowWaitOpening{
		RunID: run, ProjectID: j.project, Attempt: 1, Claim: claim, Met: met, MaxSteps: 1000,
		Steps: []store.WorkflowWaitStep{waitStepOf("two", domain.StepTypeWaitForEvent,
			store.WorkflowWaitSpec{Kind: store.WorkflowWaitEvent, EventKey: "order.paid"})},
	}, func(json.RawMessage, json.RawMessage) bool { return true })
	require.NoError(t, err)
	return answer
}

// A later claim opens a wait as the first save of its call, with met counting the row an earlier claim saved as
// running. The call then saves the next try of that row, and the reply to the opening is lost, so the opening is
// sent again with the same met. It is taken: the opening counts rows by the claim that first saved them, as the
// save of steps does. Before the fix it counted by saved_claim, which the retry moved to the new claim, and the run
// went to the dead letter queue as code_changed (specs/workflowall-tools, MetFix). Recorded against
// specs/workflowcall, whose journal keeps the claim that first saved a row.
func TestConform_AnOpeningSentAgainAfterARetryIsNoCodeChange(t *testing.T) {
	j := newJournalDB(t)
	r := trace(t)
	run, claim := j.running(t, j.project, j.workflow, j.version, r)

	tried := store.WorkflowStepWrite{
		Key: domain.StepKey("", "one", 0), Name: "one", Type: string(domain.StepTypeRun), State: store.StepStateRunning,
		Attempt: 1, Error: json.RawMessage(`{"message":"try again"}`),
	}
	require.Equal(t, store.WorkflowSaved, j.saveOne(t, j.save(run, claim, 0, tried)).Verdict)
	record(t, r, "Save", []any{1}, wftrace.Step("1", 1))

	next := claim + 1
	_, err := j.Pool.Exec(t.Context(), `
		WITH a AS (UPDATE run_attempts SET claim_generation = $2 WHERE run_id = $1 AND outcome IS NULL)
		UPDATE runs SET ready_generation = $2 WHERE id = $1`, run, next)
	require.NoError(t, err)
	record(t, r, "LeaseOut", nil, wftrace.Run("queued"), wftrace.Set("open", false))
	record(t, r, "Claim", nil, wftrace.Run("running"), wftrace.Set("claim", 2), wftrace.Set("open", true))

	first := j.openAs(t, run, next, 1)
	require.Equal(t, store.WorkflowSaved, first.Verdict)
	require.Equal(t, store.StepStateWaiting, first.Steps[0].State)
	record(t, r, "OpenWait", []any{2}, wftrace.Set("wait", "open"))

	retried := tried
	retried.State, retried.Attempt, retried.Error, retried.Result = store.StepStateCompleted, 2, nil, json.RawMessage(`"done"`)
	answer := j.saveOne(t, j.save(run, next, -1, retried))
	require.Equal(t, store.WorkflowSaved, answer.Verdict)
	require.True(t, answer.Steps[0].Fresh, "the next try changes the row")
	see(t, r)

	again := j.openAs(t, run, next, 1)
	require.Equal(t, store.WorkflowSaved, again.Verdict, "the opening sent again is not code that changed")
	assert.Equal(t, store.StepStateWaiting, again.Steps[0].State)
	var waits int
	require.NoError(t, j.Pool.QueryRow(t.Context(),
		`SELECT count(*) FROM workflow_run_waits WHERE run_id = $1`, run).Scan(&waits))
	assert.Equal(t, 1, waits, "the opening sent again opens nothing twice")
	var firstClaim int64
	require.NoError(t, j.Pool.QueryRow(t.Context(), `SELECT first_claim FROM workflow_run_steps WHERE run_id = $1 AND step_key = $2`,
		run, domain.StepKey("", "two", 0)).Scan(&firstClaim))
	assert.Equal(t, next, firstClaim, "the opening writes the claim that first saved its row")
	see(t, r)

	tracelog.Conform(t, r.Log(), workflowCall)
}

// holdAttempt locks the open attempt of the run in a transaction that saves the race "first" as won by branch b,
// as the save that decides a race does, and returns the transaction and its backend.
func (w *workflowWaits) holdAttempt(t *testing.T, run string) (pgx.Tx, int) {
	t.Helper()
	tx, err := w.Pool.Begin(t.Context())
	require.NoError(t, err)
	t.Cleanup(func() { _ = tx.Rollback(context.WithoutCancel(t.Context())) })
	var pid int
	require.NoError(t, tx.QueryRow(t.Context(), `SELECT pg_backend_pid()`).Scan(&pid))
	_, err = tx.Exec(t.Context(),
		`SELECT 1 FROM run_attempts WHERE run_id = $1 AND outcome IS NULL FOR NO KEY UPDATE`, run)
	require.NoError(t, err)
	_, err = tx.Exec(t.Context(), `
		INSERT INTO workflow_run_steps (run_id, step_key, project_id, counter, saved_claim, branch, name, kind, state,
			decided_by)
		VALUES ($1, $2, $3, 0, 1, '', 'first', 'race', 'completed', 'b')`,
		run, domain.StepKey("", "first", 0), w.project)
	require.NoError(t, err)
	return tx, pid
}

// waitBehind returns once a statement waits for a lock the backend holds.
func (w *workflowWaits) waitBehind(t *testing.T, pid int) {
	t.Helper()
	require.Eventually(t, func() bool {
		var n int
		require.NoError(t, w.Pool.QueryRow(t.Context(),
			`SELECT count(*) FROM pg_stat_activity WHERE $1 = ANY(pg_blocking_pids(pid))`, pid).Scan(&n))
		return n > 0
	}, 10*time.Second, 10*time.Millisecond, "nothing waits for the attempt")
}

// lostWait is the wait of branch a of the race "first".
func lostWait() store.WorkflowWaitStep {
	step := waitStepOf("paid", domain.StepTypeWaitForEvent, store.WorkflowWaitSpec{Kind: store.WorkflowWaitEvent, EventKey: "order.paid"})
	step.Branch = "first:0:a"
	step.Key = domain.StepKey(step.Branch, step.Name, 0)
	return step
}

// A wait under a branch is written while the save that decides its race holds the attempt. Whoever writes it
// waits for the attempt and then reads whether the branch lost in a snapshot taken after that wait, so it sees the
// decision that committed meanwhile and closes the wait as it opens (specs/workflowselect, rule 3). The opening
// reads it in a statement after its lock. The save of steps reads it in the statement that waits for the lock,
// where workflow_branch_lost was STABLE and so read the snapshot from before the wait: the row was written
// waiting under a branch that had lost. Recorded against specs/workflowwait up to the opening, which never opens.
func TestConform_AWaitWrittenBehindTheDecisionOfItsRaceSeesIt(t *testing.T) {
	w := newWorkflowWaits(t)

	t.Run("the opening", func(t *testing.T) {
		shape := waitShape{kind: []string{"event"}, dur: []string{"Never"}, after: []string{"{}"}}
		rec := shape.recorder()
		run := w.runningWorkflow(t)
		record(t, rec, "Create", nil, wftrace.Set("created", true))
		record(t, rec, "Claim", nil, wftrace.Run("running"))
		tx, pid := w.holdAttempt(t, run)

		var answer store.WorkflowSaveAnswer
		var openErr error
		group := tasks.New(t)
		group.Go(func() {
			answer, openErr = w.q.OpenWorkflowWaits(t.Context(), store.WorkflowWaitOpening{
				RunID: run, ProjectID: w.project, Attempt: 1, Claim: 1, Met: -1, MaxSteps: 1000,
				Steps: []store.WorkflowWaitStep{lostWait()},
			}, func(json.RawMessage, json.RawMessage) bool { return true })
		})
		w.waitBehind(t, pid)
		require.NoError(t, tx.Commit(t.Context()))
		group.Wait()

		require.NoError(t, openErr)
		require.Equal(t, store.WorkflowSaved, answer.Verdict)
		assert.Equal(t, store.StepStateFailed, answer.Steps[0].State, "the opening saw the decision")
		assert.Empty(t, w.waitRows(t, run))
		require.NoError(t, rec.See())
		shape.conform(t, rec)
	})

	t.Run("the save of steps", func(t *testing.T) {
		shape := waitShape{kind: []string{"event"}, dur: []string{"Never"}, after: []string{"{}"}}
		rec := shape.recorder()
		run := w.runningWorkflow(t)
		record(t, rec, "Create", nil, wftrace.Set("created", true))
		record(t, rec, "Claim", nil, wftrace.Run("running"))
		tx, pid := w.holdAttempt(t, run)

		step := lostWait()
		var answers []store.WorkflowSaveAnswer
		var saveErr error
		group := tasks.New(t)
		group.Go(func() {
			answers, saveErr = w.q.SaveWorkflowSteps(t.Context(), []store.WorkflowSave{{
				RunID: run, ProjectID: w.project, Attempt: 1, Claim: 1, Met: -1, MaxSteps: 1000,
				Steps: []store.WorkflowStepWrite{{
					Key: step.Key, Branch: step.Branch, Name: step.Name, Type: step.Type, State: store.StepStateWaiting,
					Attempt: 1,
				}},
			}})
		})
		w.waitBehind(t, pid)
		require.NoError(t, tx.Commit(t.Context()))
		group.Wait()

		require.NoError(t, saveErr)
		require.Len(t, answers, 1)
		require.Equal(t, store.WorkflowSaved, answers[0].Verdict)
		assert.Equal(t, store.StepStateFailed, answers[0].Steps[0].State, "the save saw the decision")
		var state string
		require.NoError(t, w.Pool.QueryRow(t.Context(),
			`SELECT state FROM workflow_run_steps WHERE run_id = $1 AND step_key = $2`, run, step.Key).Scan(&state))
		assert.Equal(t, store.StepStateFailed, state)
		require.NoError(t, rec.See())
		shape.conform(t, rec)
	})
}

// A workflow run that ends by any move, as the end of its call or the lease sweep moves it to the dead letter
// queue, closes its open waits in the statement of the move, so the cancel of the children that the same
// statement asks for finds the child of each invoke. Before the fix the move asked for the cancel and left the
// waits open, the cancel read only closed waits, and the child ran on (specs/workflowwait, CancelReachesChild).
// Recorded against specs/workflowwait to the cancel of the child: the move is its EndMove, and the timer that
// cancels the child its CancelFire.
func TestConform_EveryEndOfAWorkflowRunCancelsTheChildrenOfItsWaits(t *testing.T) {
	w := newWorkflowWaits(t)
	for _, end := range []domain.RunStateName{domain.RunStateDeadLetter, domain.RunStateFailed, domain.RunStateCompleted} {
		t.Run(string(end), func(t *testing.T) {
			shape := waitShape{kind: []string{"child"}, dur: []string{"Never"}, after: []string{"{}"}}
			rec := shape.recorder()
			run := w.runningWorkflow(t)
			record(t, rec, "Create", nil, wftrace.Set("created", true))
			record(t, rec, "Claim", nil, wftrace.Run("running"))
			step := waitStepOf("mail", domain.StepTypeInvoke, store.WorkflowWaitSpec{
				Kind: store.WorkflowWaitInvoke, Invoke: &store.WorkflowInvokeTarget{Kind: store.InvokeJob, Slug: w.jobSlug},
			})
			answer := w.open(t, run, 0, step)
			require.Equal(t, store.WorkflowSaved, answer.Verdict)
			child := answer.Steps[0].ChildRunID
			require.NotEmpty(t, child)
			record(t, rec, "OpenCommit", nil, wftrace.Wait("1", "open"))
			var waitID string
			require.NoError(t, w.Pool.QueryRow(t.Context(),
				`SELECT id::text FROM workflow_run_waits WHERE run_id = $1`, run).Scan(&waitID))
			require.True(t, w.startChild(t, waitID).Started)
			record(t, rec, "StartKid", []any{1}, wftrace.SetKey("kids", "1", 1), wftrace.SetKey("child", "1", "running"))

			fields := store.RunFields{FinishedAt: store.WriteTime(time.Now())}
			if end != domain.RunStateCompleted {
				fields.FailureReason = domain.FailureReasonSystemError
			}
			results, err := w.q.MoveRuns(store.PlatformContext(t.Context(), store.PlatformScheduler), []store.RunMove{{
				RunID: run, From: domain.RunStateRunning, To: end, Fields: fields,
			}})
			require.NoError(t, err)
			require.NoError(t, results[0])
			record(t, rec, "EndMove", []any{string(end)}, wftrace.Run(string(end)), wftrace.Wait("1", "closed"),
				wftrace.Set("asked", true))

			rows := w.waitRows(t, run)
			require.Len(t, rows, 1)
			assert.Equal(t, store.WorkflowWaitCanceled, rows[0].State, "the end closes the wait")
			assert.Equal(t, 1, w.cancelTimers(t, run), "the end asks for the cancel of the children")
			children, err := w.q.LockWorkflowChildrenToCancel(t.Context(), []string{run})
			require.NoError(t, err)
			require.Len(t, children, 1, "the cancel finds the child")
			assert.Equal(t, child, children[0].RunID)
			assert.Equal(t, domain.RunStateCanceled, w.fireChildCancels(t, run, child), "the timer cancels the child")
			record(t, rec, "CancelFire", []any{1}, wftrace.SetKey("child", "1", "canceled"))
			shape.conform(t, rec)
		})
	}
}
