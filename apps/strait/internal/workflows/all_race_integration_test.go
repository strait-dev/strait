//go:build integration

package workflows_test

import (
	"context"
	"encoding/json"
	"strconv"
	"sync"
	"testing"

	"github.com/google/uuid"
	"github.com/leonardomso/tick"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil/tracelog/wftrace"
	"strait/internal/workflows"
)

// TestConform_RaceAndAllDecisions holds the promises of specs/workflowselect and specs/workflowall for the groups the
// client decides: the row of the race or of the failFast all is saved once, the first save wins, and its save
// closes the open waits under the branches that lost.
func TestConform_RaceAndAllDecisions(t *testing.T) {
	b := newBranchDB(t)
	ctx := t.Context()

	t.Run("WFL-140 the race row closes the open waits of the other branches, and of none else", func(t *testing.T) {
		run := b.run(t)
		us := b.wait(t, run, "fastest:0:us", "nap", "sleep")
		usInner := b.wait(t, run, "fastest:0:us/inner:0:a", "approved", "wait_for_event")
		eu := b.wait(t, run, "fastest:0:eu/inner:0:a", "nap", "sleep")
		otherGroup := b.wait(t, run, "fastest:1:us", "nap", "sleep")
		top := b.wait(t, run, "", "nap", "sleep")

		race := newRaceTrace()
		saved := b.save(t, run, decision("race", "fastest", store.StepStateCompleted, "eu", `7`, ""))
		assert.True(t, saved[0].Fresh)

		rows := b.rows(t, run)
		race.choose(t, "eu", rows[domain.StepKey("", "fastest", 0)].DecidedBy, saved[0].DecidedBy)
		race.conform(t, 2)
		for name, key := range map[string]uuid.UUID{"us": us, "us inner": usInner} {
			assert.Equal(t, store.StepStateFailed, rows[key].State, name)
			assert.Equal(t, "strait.branch_canceled", errorType(t, rows[key]), name)
		}
		for name, key := range map[string]uuid.UUID{"winner": eu, "second group of the name": otherGroup, "outside": top} {
			assert.Equal(t, store.StepStateWaiting, rows[key].State, name)
		}
	})

	t.Run("WFL-142 a replay gets the saved winner, and another winner sent later changes nothing", func(t *testing.T) {
		run := b.run(t)
		eu := b.wait(t, run, "fastest:0:eu", "nap", "sleep")
		race := newRaceTrace()
		first := b.save(t, run, decision("race", "fastest", store.StepStateCompleted, "us", `1`, ""))
		race.choose(t, "us", b.rows(t, run)[domain.StepKey("", "fastest", 0)].DecidedBy, first[0].DecidedBy)

		again := b.save(t, run, decision("race", "fastest", store.StepStateCompleted, "eu", `2`, ""))
		race.choose(t, "eu", b.rows(t, run)[domain.StepKey("", "fastest", 0)].DecidedBy, again[0].DecidedBy)
		race.conform(t, 2)
		assert.False(t, again[0].Fresh)
		assert.Equal(t, "us", again[0].DecidedBy, "the client goes on with the saved winner")
		assert.JSONEq(t, `1`, string(again[0].Result))
		rows := b.rows(t, run)
		assert.Equal(t, "us", rows[domain.StepKey("", "fastest", 0)].DecidedBy)
		assert.Equal(t, store.StepStateFailed, rows[eu].State, "the first winner closed the wait of eu")
		assert.False(t, b.lost(t, run, "fastest:0:us"), "the branch that won keeps going")
		assert.True(t, b.lost(t, run, "fastest:0:eu"))
	})

	t.Run("WFL-143 two branches that end together give one winner: the row in the journal", func(t *testing.T) {
		for round := range 20 {
			run := b.run(t)
			labels := []string{"us", "eu"}
			var mu sync.Mutex
			var told []string
			_, err := tick.RunAll(ctx, tick.NoLimit, func(_ context.Context, g *tick.Group) (tick.None, error) {
				for _, label := range labels {
					g.Go(label, func(ctx context.Context) ([]store.WorkflowSaveAnswer, error) {
						answers, err := b.q.SaveWorkflowSteps(ctx, []store.WorkflowSave{
							b.saveOf(run, decision("race", "fastest", store.StepStateCompleted, label, `"`+label+`"`, "")),
						})
						if err == nil {
							mu.Lock()
							told = append(told, answers[0].Steps[0].DecidedBy)
							mu.Unlock()
						}
						return answers, err
					})
				}
				return tick.None{}, nil
			})
			require.NoError(t, err)
			row := b.rows(t, run)[domain.StepKey("", "fastest", 0)]
			require.Contains(t, labels, row.DecidedBy, "round %d", round)
			assert.JSONEq(t, `"`+row.DecidedBy+`"`, string(row.Result), "round %d: the winner keeps its own result", round)
			// Two calls, each with the step of its branch and its save, in an order the test does not know.
			race := newRaceTrace()
			race.told(t, told...)
			race.see(t, row.DecidedBy)
			race.conform(t, 6)
		}

		// Two saves of one group, as a client sends again a save whose answer it lost, go in two rounds.
		run := b.run(t)
		answers, err := b.q.SaveWorkflowSteps(ctx, []store.WorkflowSave{
			b.saveOf(run, decision("race", "fastest", store.StepStateCompleted, "us", `1`, "")),
			b.saveOf(run, decision("race", "fastest", store.StepStateCompleted, "eu", `2`, "")),
		})
		require.NoError(t, err)
		require.Equal(t, store.WorkflowSaved, answers[0].Verdict)
		require.Equal(t, store.WorkflowSaved, answers[1].Verdict)
		assert.True(t, answers[0].Steps[0].Fresh)
		assert.False(t, answers[1].Steps[0].Fresh)
		assert.Equal(t, "us", answers[1].Steps[0].DecidedBy)
		race := newRaceTrace()
		race.choose(t, "us", "us", answers[0].Steps[0].DecidedBy)
		race.choose(t, "eu", b.rows(t, run)[domain.StepKey("", "fastest", 0)].DecidedBy, answers[1].Steps[0].DecidedBy)
		race.conform(t, 2)
	})

	t.Run("WFL-141 a failure that ends first decides the race", func(t *testing.T) {
		run := b.run(t)
		eu := b.wait(t, run, "fastest:0:eu", "nap", "sleep")
		race := newRaceTrace()
		saved := b.save(t, run, decision("race", "fastest", store.StepStateFailed, "us", "", `{"message":"boom"}`))
		assert.True(t, saved[0].Fresh)
		assert.Equal(t, store.StepStateFailed, saved[0].State)
		rows := b.rows(t, run)
		race.choose(t, "us", rows[domain.StepKey("", "fastest", 0)].DecidedBy, saved[0].DecidedBy)
		race.conform(t, 2)
		assert.Equal(t, "us", rows[domain.StepKey("", "fastest", 0)].DecidedBy)
		assert.Equal(t, store.StepStateFailed, rows[eu].State)
	})

	t.Run("WFL-133 WFL-135 under failFast the first failure is the all row, and it closes every open wait of the group", func(t *testing.T) {
		run := b.run(t)
		one := b.wait(t, run, "pages:0:1", "nap", "sleep")
		nested := b.wait(t, run, "pages:0:4/sub:0:x", "nap", "sleep")
		other := b.wait(t, run, "pages:1:1", "nap", "sleep")
		// Item i is branch i+1 of specs/workflowall, whose outcome is the branch that failed first and whose seen
		// is the outcomes the client was told.
		all := wftrace.New(wftrace.Vars{}, wftrace.Set("outcome", 0), wftrace.Set("seen", []any{}))
		told := func(saved []store.WorkflowSavedStep) {
			item, err := strconv.Atoi(saved[0].DecidedBy)
			require.NoError(t, err)
			decided, err := strconv.Atoi(b.rows(t, run)[domain.StepKey("", "pages", 0)].DecidedBy)
			require.NoError(t, err)
			require.NoError(t, all.Record("Return", nil, wftrace.Set("outcome", decided+1), wftrace.Set("seen", []any{[]any{item + 1}})))
		}
		saved := b.save(t, run, decision("all", "pages", store.StepStateFailed, "3", "", `{"message":"boom"}`))
		assert.True(t, saved[0].Fresh)
		told(saved)

		rows := b.rows(t, run)
		assert.Equal(t, "3", rows[domain.StepKey("", "pages", 0)].DecidedBy)
		for name, key := range map[string]uuid.UUID{"branch 1": one, "nested in branch 4": nested} {
			assert.Equal(t, store.StepStateFailed, rows[key].State, name)
			assert.Equal(t, "strait.branch_canceled", errorType(t, rows[key]), name)
		}
		assert.Equal(t, store.StepStateWaiting, rows[other].State, "the next all of that name is another group")
		for _, branch := range []string{"pages:0:0", "pages:0:3", "pages:0:9/sub:0:x"} {
			assert.True(t, b.lost(t, run, branch), "no branch of a failed all goes on: %s", branch)
		}

		// A second failure, saved by a branch that was still under way, changes nothing.
		again := b.save(t, run, decision("all", "pages", store.StepStateFailed, "1", "", `{"message":"later"}`))
		assert.False(t, again[0].Fresh)
		assert.Equal(t, "3", again[0].DecidedBy)
		told(again)
		// A call reaches items 0 to 3 and saves the failure of 3 before its all returns.
		conformAll(t, all, allShape(t, 4, 2, 4), 6)
	})

	t.Run("WFL-140 a wait that a branch that lost opens later is closed at once", func(t *testing.T) {
		run := b.run(t)
		race := newRaceTrace()
		decided := b.save(t, run, decision("race", "fastest", store.StepStateCompleted, "eu", `7`, ""))
		race.choose(t, "eu", b.rows(t, run)[domain.StepKey("", "fastest", 0)].DecidedBy, decided[0].DecidedBy)
		race.conform(t, 2)

		late := write("fastest:0:us", "nap", 0, "sleep", store.StepStateWaiting)
		winner := write("fastest:0:eu/inner:0:a", "nap", 0, "sleep", store.StepStateWaiting)
		saved := b.save(t, run, late, winner)
		assert.Equal(t, store.StepStateFailed, saved[0].State)
		assert.Equal(t, store.StepStateWaiting, saved[1].State)
		rows := b.rows(t, run)
		assert.Equal(t, "strait.branch_canceled", errorType(t, rows[late.Key]))

		// A step of a loser that ended is still saved, so its work is in the journal.
		work := write("fastest:0:us", "charge", 0, "run", store.StepStateCompleted)
		saved = b.save(t, run, work)
		assert.True(t, saved[0].Fresh)
		assert.Equal(t, store.StepStateCompleted, b.rows(t, run)[work.Key].State)
	})

	t.Run("WFL-140 a save that decides a group and a wait of a loser sent in the same group are saved in turn", func(t *testing.T) {
		run := b.run(t)
		late := write("fastest:0:us", "nap", 0, "sleep", store.StepStateWaiting)
		answers, err := b.q.SaveWorkflowSteps(ctx, []store.WorkflowSave{
			b.saveOf(run, decision("race", "fastest", store.StepStateCompleted, "eu", `7`, "")),
			b.saveOf(run, late),
		})
		require.NoError(t, err)
		require.Equal(t, store.WorkflowSaved, answers[1].Verdict)
		assert.Equal(t, store.StepStateFailed, b.rows(t, run)[late.Key].State, "no wait of a branch that lost stays open")
		race := newRaceTrace()
		race.choose(t, "eu", b.rows(t, run)[domain.StepKey("", "fastest", 0)].DecidedBy, answers[0].Steps[0].DecidedBy)
		race.conform(t, 2)
	})
}

// TestBranchSQL holds the functions of migration 000106 to the Go code they stand for.
func TestBranchSQL(t *testing.T) {
	b := newBranchDB(t)
	cases := []struct {
		branch, name string
		counter      int
	}{
		{"", "charge", 0},
		{"", "charge", 12},
		{"pages:0:3", "fetch", 1},
		{"pages:0:3/sub%3Ax:2:k%2Fv", "fé tch", 0},
		{workflows.ChildBranch("", "g%:/", 0, "€/:%"), "名前", 99999},
	}
	for _, c := range cases {
		var key uuid.UUID
		require.NoError(t, b.pool.QueryRow(t.Context(), `SELECT workflow_step_key($1, $2, $3)`, c.branch, c.name, c.counter).Scan(&key))
		assert.Equal(t, domain.StepKey(c.branch, c.name, c.counter), key, "WFL-137 the key of %+v", c)
	}
	for _, text := range []string{"plain", "a/b:c%d", "%2F", "%252F", "€:"} {
		var escaped, back string
		require.NoError(t, b.pool.QueryRow(t.Context(),
			`SELECT workflow_branch_escape($1), workflow_branch_unescape(workflow_branch_escape($1))`, text).Scan(&escaped, &back))
		assert.Equal(t, workflows.EscapeBranchPart(text), escaped, text)
		assert.Equal(t, text, back, text)
	}
	assert.False(t, b.lost(t, b.run(t), ""), "a step outside of groups never lost")
}

// lost asks the database whether a group around the branch was decided against it.
func (b *branchDB) lost(t *testing.T, runID, branch string) bool {
	t.Helper()
	var lost bool
	require.NoError(t, b.pool.QueryRow(t.Context(), `SELECT workflow_branch_lost($1, $2)`, runID, branch).Scan(&lost))
	return lost
}

// errorType is the type of the saved error of a row.
func errorType(t *testing.T, row store.JournalRow) string {
	t.Helper()
	if row.Error == nil {
		return ""
	}
	var e struct {
		Type string `json:"type"`
	}
	require.NoError(t, json.Unmarshal(row.Error, &e))
	return e.Type
}
