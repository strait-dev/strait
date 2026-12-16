//go:build integration

package store_test

import (
	"encoding/json"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil/tracelog"
	"strait/internal/testutil/tracelog/wftrace"
)

// A call of a later claim saves the next try of a step an earlier claim saved as running, and its reply is lost.
// The same save sent again is taken: the row still counts as one the code met, because met counts rows by the
// claim that first saved them. Before the fix the retry moved saved_claim to the new claim, the resend counted one
// row less than met, and the run went to the dead letter queue as code_changed (specs/workflowall-tools,
// WorkflowAllToolsBrokenMetResend). The model keeps the claim that first saved a row in journal, so the retry
// changes nothing it holds.
func TestConform_SaveWorkflowSteps_ResentRetryIsNoCodeChange(t *testing.T) {
	t.Parallel()
	j := newJournalDB(t)
	r := trace(t)
	run, claim := j.running(t, j.project, j.workflow, j.version, r)

	tried := store.WorkflowStepWrite{
		Key: domain.StepKey("", "one", 0), Name: "one", Type: string(domain.StepTypeRun), State: store.StepStateRunning,
		Attempt: 1, Error: json.RawMessage(`{"message":"try again"}`),
	}
	require.Equal(t, store.WorkflowSaved, j.saveOne(t, j.save(run, claim, 0, tried)).Verdict)
	record(t, r, "Save", []any{1}, wftrace.Step("1", 1))

	// The lease of the first call runs out and a second claim takes the run, as the sweep and the queue do.
	next := claim + 1
	_, err := j.Pool.Exec(t.Context(), `
		WITH a AS (UPDATE run_attempts SET claim_generation = $2 WHERE run_id = $1 AND outcome IS NULL)
		UPDATE runs SET ready_generation = $2 WHERE id = $1`, run, next)
	require.NoError(t, err)
	record(t, r, "LeaseOut", nil, wftrace.Run("queued"), wftrace.Set("open", false))
	record(t, r, "Claim", nil, wftrace.Run("running"), wftrace.Set("claim", 2), wftrace.Set("open", true))

	retried := tried
	retried.State, retried.Attempt, retried.Error, retried.Result = store.StepStateCompleted, 2, nil, json.RawMessage(`"done"`)
	first := j.saveOne(t, j.save(run, next, 1, retried))
	require.Equal(t, store.WorkflowSaved, first.Verdict)
	require.True(t, first.Steps[0].Fresh, "the next try changes the row")
	see(t, r)

	again := j.saveOne(t, j.save(run, next, 1, retried))
	require.Equal(t, store.WorkflowSaved, again.Verdict, "the same save sent again is not code that changed")
	assert.False(t, again.Steps[0].Fresh)
	assert.Equal(t, store.StepStateCompleted, again.Steps[0].State)
	assert.Equal(t, 2, again.Steps[0].Attempt)
	see(t, r)

	var savedClaim, firstClaim int64
	require.NoError(t, j.Pool.QueryRow(t.Context(),
		`SELECT saved_claim, first_claim FROM workflow_run_steps WHERE run_id = $1`, run).Scan(&savedClaim, &firstClaim))
	assert.Equal(t, next, savedClaim, "the claim that saved the last try")
	assert.Equal(t, claim, firstClaim, "the claim that first saved the row")

	// A save that did meet another journal is still refused.
	assert.Equal(t, store.WorkflowCodeChanged, j.saveOne(t, j.save(run, next, 0, stepWrite("two", `2`))).Verdict)
	see(t, r)

	tracelog.Conform(t, r.Log(), workflowCall)
}

// The next try of a running step ends it completed or failed, or leaves it running; it never makes it waiting
// (design.md section 2, domain.TransitionStep). A save of the same key as a wait keeps the row as it is.
func TestConform_SaveWorkflowSteps_RunningStepNeverWaits(t *testing.T) {
	t.Parallel()
	j := newJournalDB(t)
	r := trace(t)
	run, claim := j.running(t, j.project, j.workflow, j.version, r)

	tried := store.WorkflowStepWrite{
		Key: domain.StepKey("", "one", 0), Name: "one", Type: string(domain.StepTypeRun), State: store.StepStateRunning,
		Attempt: 1, Error: json.RawMessage(`{"message":"try again"}`),
	}
	require.Equal(t, store.WorkflowSaved, j.saveOne(t, j.save(run, claim, -1, tried)).Verdict)
	record(t, r, "Save", []any{1}, wftrace.Step("1", 1))

	asWait := tried
	asWait.State, asWait.Attempt, asWait.Error = store.StepStateWaiting, 2, nil
	answer := j.saveOne(t, j.save(run, claim, -1, asWait))
	require.Equal(t, store.WorkflowSaved, answer.Verdict)
	assert.Equal(t, store.StepStateRunning, answer.Steps[0].State, "the row stays running")
	assert.Equal(t, 1, answer.Steps[0].Attempt)
	see(t, r)

	tracelog.Conform(t, r.Log(), workflowCall)
}

// The end of a call reads whether its claim saved a step while it holds the attempt, so a save of the claim cannot
// commit between that read and the move. The save waits for the end, then finds its claim gone: the call that
// saved nothing is counted as empty, and nothing it sent is in the journal. Before the fix the end locked only the
// run, the save committed while the end decided, and a call that had saved a step was counted as empty, which
// takes a run that makes progress to the dead letter queue (specs/workflowall-tools,
// WorkflowAllToolsBrokenEndRace). The model sees the end of a call that saved nothing as its lease running out,
// and the late save as refused.
func TestConform_EndWorkflowCall_SaveWaitsForTheEnd(t *testing.T) {
	t.Parallel()
	j := newJournalDB(t)
	r := trace(t)
	run, claim := j.running(t, j.project, j.workflow, j.version, r)

	saved := make(chan endSaveResult, 1)
	var (
		once      sync.Once
		duringEnd bool
	)
	move, err := j.q.EndWorkflowCall(t.Context(), scopedProject(j.project),
		store.WorkflowCallEnd{RunID: run, Attempt: 1, Claim: claim},
		func(state store.WorkflowCallState) store.WorkflowCallMove {
			once.Do(func() {
				go func() {
					answers, err := j.q.SaveWorkflowSteps(t.Context(), []store.WorkflowSave{j.save(run, claim, -1, stepWrite("one", `1`))})
					if err == nil && len(answers) != 1 {
						err = errors.New("one save has one answer")
					}
					var answer store.WorkflowSaveAnswer
					if err == nil {
						answer = answers[0]
					}
					saved <- endSaveResult{answer: answer, err: err}
				}()
				duringEnd = j.saveAnsweredBeforeItWaits(t, saved)
			})
			// The decider of a call that timed out: one that saved goes on, an empty one counts.
			if state.Saved {
				return store.WorkflowCallMove{To: domain.RunStateQueued}
			}
			return store.WorkflowCallMove{To: domain.RunStateQueued, NextAttempt: true}
		})
	require.NoError(t, err)
	require.False(t, duringEnd, "a save of the claim committed while the end of its call decided")
	require.True(t, move.NextAttempt)
	record(t, r, "LeaseOut", nil, wftrace.Run("queued"), wftrace.Set("open", false))

	late := <-saved
	require.NoError(t, late.err)
	assert.Equal(t, store.WorkflowClaimLost, late.answer.Verdict, "the save waited for the end and lost its claim")
	var rows, attempt int
	require.NoError(t, j.Pool.QueryRow(t.Context(), `
		SELECT (SELECT count(*) FROM workflow_run_steps WHERE run_id = r.id), r.attempt FROM runs r WHERE r.id = $1`,
		run).Scan(&rows, &attempt))
	assert.Zero(t, rows)
	assert.Equal(t, 2, attempt, "the call saved nothing, so it counts")
	record(t, r, "Refused", []any{1})

	tracelog.Conform(t, r.Log(), workflowCall)
}

// endSaveResult is the answer of a save sent while the end of its call is open.
type endSaveResult struct {
	answer store.WorkflowSaveAnswer
	err    error
}

// saveAnsweredBeforeItWaits reports whether a save started inside the end of a call answered before it was seen
// waiting for a lock. A save of the fixed code waits for the attempt the end holds.
func (j *journalDB) saveAnsweredBeforeItWaits(t *testing.T, saved chan endSaveResult) bool {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		select {
		case got := <-saved:
			saved <- got
			return true
		default:
		}
		// pg_stat_activity keeps the first kilobyte of a query, which holds the start of workflowSaveSQL.
		var waiting int
		require.NoError(t, j.Pool.QueryRow(t.Context(), `
			SELECT count(*) FROM pg_stat_activity
			WHERE datname = current_database() AND wait_event_type = 'Lock' AND query LIKE '%WITH saves AS MATERIALIZED%'`).
			Scan(&waiting))
		if waiting > 0 {
			return false
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("the save neither answered nor waited for a lock")
	return false
}
