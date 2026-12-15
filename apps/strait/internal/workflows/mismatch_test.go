package workflows

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

// endOf runs the end of a call through the decider, as the engine does, for a run held by the call.
func endOf(t *testing.T, end CallEnd, state store.WorkflowCallState) store.WorkflowCallMove {
	t.Helper()
	policy, err := parseRetryPolicy(nil)
	require.NoError(t, err)
	state.Held = true
	if state.MaxAttempts == 0 {
		state.MaxAttempts = 3
	}
	if state.Attempt == 0 {
		state.Attempt = 1
	}
	d := decider{end: end, policy: policy, now: time.Unix(1_700_000_000, 0), random: 0.5}
	return d.decide(state)
}

// requireCodeChanged checks the end of a run whose code changed: dead letter at once, reason code_changed, no new
// attempt and no timer (rule 6, WFL-038).
func requireCodeChanged(t *testing.T, move store.WorkflowCallMove) {
	t.Helper()
	assert.Equal(t, domain.RunStateDeadLetter, move.To)
	assert.Equal(t, domain.FailureReasonCodeChanged, move.Reason)
	assert.False(t, move.NextAttempt, "a code change spends no attempt")
	assert.Nil(t, move.DueAt, "a code change schedules nothing")
	assert.Nil(t, move.VersionGone)
}

// changedEnd is what a client sends when its walk found a change: it runs nothing and answers code_changed.
func changedEnd() CallEnd {
	return CallEnd{Outcome: &Outcome{Protocol: ProtocolVersion, Outcome: OutcomeCodeChanged}}
}

var oldCode = []codeItem{runStep("a"), runStep("b"), runStep("c")}

func TestMismatchRows(t *testing.T) {
	t.Parallel()
	journal := rowsOf(oldCode, 2) // a and b are saved; c is the next new step.
	require.Len(t, journal, 2)

	cases := []struct {
		row, name string
		code      []codeItem
		changed   bool
	}{
		{"WFL-030", "a step got another name", []codeItem{runStep("a"), runStep("renamed"), runStep("c")}, true},
		{"WFL-031", "a saved step was removed", []codeItem{runStep("a"), runStep("c")}, true},
		{"WFL-032", "a step was added before saved steps", []codeItem{runStep("new"), runStep("a"), runStep("b")}, true},
		{"WFL-033", "two saved steps swapped places: names decide, not the order (protocol, section 5)", []codeItem{runStep("b"), runStep("a"), runStep("c")}, false},
		{"WFL-034", "a saved run step is now a sleep", []codeItem{runStep("a"), sleepStep("b"), runStep("c")}, true},
		{"WFL-035", "a name is called twice now: the second call is new work", []codeItem{runStep("a"), runStep("b"), runStep("b"), runStep("c")}, false},
		{"same code", "the code did not change", oldCode, false},
	}
	for _, tc := range cases {
		t.Run(tc.row+" "+tc.name, func(t *testing.T) {
			t.Parallel()
			result := walk(tc.code, journal)
			assert.Equal(t, tc.changed, result.changed)
			if !tc.changed {
				assert.Equal(t, len(journal), result.met, "code that fits met every row")
				assert.NotEmpty(t, result.next, "and goes on with new work")
				return
			}
			// The client runs nothing and answers code_changed; the server ends the run.
			requireCodeChanged(t, endOf(t, changedEnd(), store.WorkflowCallState{}))
		})
	}

	t.Run("WFL-035 the second call of a name gets counter 1", func(t *testing.T) {
		t.Parallel()
		result := walk([]codeItem{runStep("a"), runStep("b"), runStep("b")}, journal)
		assert.Equal(t, []string{"/b#1"}, result.next)
	})
}

func TestEndOfCodeChecks(t *testing.T) {
	t.Parallel()
	t.Run("WFL-036 code that returns before rows it never met does not complete", func(t *testing.T) {
		t.Parallel()
		shorter := []codeItem{runStep("a")}
		journal := rowsOf(oldCode, 3)
		result := walk(shorter, journal)
		require.Empty(t, result.next, "the function returned")
		assert.True(t, result.changed)
		// A client that answers completed anyway is caught by the check at the end (rule 2).
		end := CallEnd{Outcome: &Outcome{Protocol: ProtocolVersion, Outcome: OutcomeCompleted, Met: new(result.met)}}
		assert.True(t, end.countsRows())
		requireCodeChanged(t, endOf(t, end, store.WorkflowCallState{Rows: len(journal)}))
	})

	t.Run("a completed call that met every row completes", func(t *testing.T) {
		t.Parallel()
		journal := rowsOf(oldCode, 3)
		result := walk(oldCode, journal)
		require.False(t, result.changed)
		end := CallEnd{Outcome: &Outcome{Protocol: ProtocolVersion, Outcome: OutcomeCompleted, Met: new(result.met)}}
		move := endOf(t, end, store.WorkflowCallState{Rows: len(journal)})
		assert.Equal(t, domain.RunStateCompleted, move.To)
	})

	t.Run("only a completed call counts the journal", func(t *testing.T) {
		t.Parallel()
		for _, outcome := range []string{OutcomeFailed, OutcomeWaiting, OutcomeContinue, OutcomeCodeChanged} {
			end := CallEnd{Outcome: &Outcome{Protocol: ProtocolVersion, Outcome: outcome, Met: new(1)}}
			assert.False(t, end.countsRows(), outcome)
		}
		assert.False(t, CallEnd{}.countsRows())
	})
}

func TestCodeChangedEndsAtOnce(t *testing.T) {
	t.Parallel()
	t.Run("WFL-038 a code_changed dead letter spends no attempt and schedules nothing", func(t *testing.T) {
		t.Parallel()
		for _, state := range []store.WorkflowCallState{
			{Attempt: 1, MaxAttempts: 3},
			{Attempt: 3, MaxAttempts: 3},
			{Attempt: 1, MaxAttempts: 3, Saved: true},
			{Attempt: 2, MaxAttempts: 3, PauseRequested: true},
		} {
			requireCodeChanged(t, endOf(t, changedEnd(), state))
		}
	})

	t.Run("WFL-037 a run that wakes on changed code ends at its first call after the wake", func(t *testing.T) {
		t.Parallel()
		code := []codeItem{runStep("a"), sleepStep("nap"), runStep("b")}
		journal := []journalRow{
			{name: "a", stepType: domain.StepTypeRun},
			{name: "nap", stepType: domain.StepTypeSleep}, // the wait is closed: the row is completed.
		}
		require.False(t, walk(code, journal).changed)
		renamed := []codeItem{runStep("a"), sleepStep("rest"), runStep("b")}
		result := walk(renamed, journal)
		assert.True(t, result.changed)
		requireCodeChanged(t, endOf(t, changedEnd(), store.WorkflowCallState{}))
	})

	t.Run("WFL-039 the end is the same for a run on a worker", func(t *testing.T) {
		t.Parallel()
		// The decision reads no mode: the gateway ends a worker's call through the same decider.
		requireCodeChanged(t, endOf(t, CallEnd{Outcome: &Outcome{Protocol: ProtocolVersion, Outcome: OutcomeCodeChanged}}, store.WorkflowCallState{}))
	})
}

func TestRaceRowsCountAsMet(t *testing.T) {
	t.Parallel()
	code := []codeItem{runStep("a"), raceOf("r", map[string][]codeItem{"x": {runStep("x")}, "y": {runStep("y")}}), runStep("b")}
	journal := []journalRow{
		{name: "a", stepType: domain.StepTypeRun},
		{branch: "r:0:x", name: "x", stepType: domain.StepTypeRun},
		// The loser ended later and was saved too, so its work is in the journal.
		{branch: "r:0:y", name: "y", stepType: domain.StepTypeRun},
		{name: "r", stepType: domain.StepTypeRace},
	}
	result := walk(code, journal)
	assert.False(t, result.changed, "a saved winner stands for its whole race (rule 3)")
	assert.Equal(t, len(journal), result.met)
	assert.Equal(t, []string{"/b#0"}, result.next)
}
