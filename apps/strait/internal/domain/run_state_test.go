package domain

import (
	"encoding/json"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"regexp"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// glossaryRunStates is written out by hand on purpose: adding a state must mean
// editing this list.
var glossaryRunStates = []RunStateName{
	"scheduled", "queued", "running", "waiting", "paused", "completed", "failed",
	"timed_out", "expired", "canceled", "dead_letter",
}

type runStateMove struct{ from, to RunStateName }

// documentedRunMoves reads the move table in testdata.
func documentedRunMoves(t *testing.T) map[runStateMove]bool {
	t.Helper()
	body, err := os.ReadFile("testdata/run_state_moves.md")
	require.NoError(t, err)

	quoted := regexp.MustCompile("`([a-z_]+)`")
	moves := map[runStateMove]bool{}
	for line := range strings.Lines(string(body)) {
		cells := strings.Split(strings.TrimSpace(line), "|")
		if len(cells) != 4 {
			continue
		}
		for _, from := range quoted.FindAllStringSubmatch(cells[1], -1) {
			for _, to := range quoted.FindAllStringSubmatch(cells[2], -1) {
				moves[runStateMove{from: RunStateName(from[1]), to: RunStateName(to[1])}] = true
			}
		}
	}
	return moves
}

func reasonFor(state RunStateName) FailureReason {
	if state == RunStateFailed || state == RunStateDeadLetter {
		return FailureReasonJobError
	}
	return FailureReasonNone
}

func requireInvalidMove(t *testing.T, err error, from, to RunStateName) {
	t.Helper()
	var invalid *InvalidTransitionError
	require.ErrorAs(t, err, &invalid)
	assert.Equal(t, "run", invalid.Subject)
	assert.Equal(t, string(from), invalid.From)
	assert.Equal(t, string(to), invalid.To)
	assert.Equal(t, "invalid transition: "+string(from)+" -> "+string(to), err.Error())
}

func requireUnknownValue(t *testing.T, err error, subject string) {
	t.Helper()
	var unknown *UnknownValueError
	require.ErrorAs(t, err, &unknown)
	assert.Equal(t, subject, unknown.Subject)
}

func TestDOM020_ParseEveryRunState(t *testing.T) {
	t.Parallel()
	for _, want := range glossaryRunStates {
		got, err := ParseRunState(string(want))
		require.NoError(t, err)
		assert.Equal(t, want, got)

		var scanned RunStateName
		require.NoError(t, scanned.Scan([]byte(want)))
		assert.Equal(t, want, scanned)

		encoded, err := json.Marshal(want)
		require.NoError(t, err)
		var decoded RunStateName
		require.NoError(t, json.Unmarshal(encoded, &decoded))
		assert.Equal(t, want, decoded)
	}
}

func TestDOM021_RUNS091_RetiredStateNamesRejected(t *testing.T) {
	t.Parallel()
	for _, retired := range []string{
		"delayed", "dequeued", "executing", "crashed", "system_failed", "replay_staged", "compensating",
	} {
		t.Run("DOM-021 RUNS-091 "+retired, func(t *testing.T) {
			t.Parallel()
			_, err := ParseRunState(retired)
			requireUnknownValue(t, err, "run_state")

			var scanned RunStateName
			requireUnknownValue(t, scanned.Scan(retired), "run_state")

			var decoded RunStateName
			require.Error(t, json.Unmarshal([]byte(strconv.Quote(retired)), &decoded))
			assert.Empty(t, decoded)
		})
	}
}

func TestDOM022_HostileStateStrings(t *testing.T) {
	t.Parallel()
	for _, raw := range []string{
		"", "\x00", "queued\x00", "QUEUED", "Queued", " queued", "queued ", "queued\n",
		strings.Repeat("q", 1<<16),
	} {
		got, err := ParseRunState(raw)
		requireUnknownValue(t, err, "run_state")
		assert.Empty(t, got)
	}
	var scanned RunStateName
	requireUnknownValue(t, scanned.Scan(nil), "run_state")
	requireUnknownValue(t, scanned.Scan(7), "run_state")
}

func TestDOM024_UnknownStateIsNotWritten(t *testing.T) {
	t.Parallel()
	for _, state := range []RunStateName{"", "bogus", "executing"} {
		value, err := state.Value()
		requireUnknownValue(t, err, "run_state")
		assert.Nil(t, value)

		_, err = json.Marshal(state)
		require.Error(t, err)
	}
	value, err := RunStateQueued.Value()
	require.NoError(t, err)
	assert.Equal(t, "queued", value)
}

func TestRunMovesAllowed(t *testing.T) {
	t.Parallel()
	moves := []struct {
		rows     string
		from, to RunStateName
	}{
		{rows: "DOM-025 RUNS-062", from: RunStateScheduled, to: RunStateQueued},
		{rows: "DOM-026 RUNS-063", from: RunStateScheduled, to: RunStateCanceled},
		{rows: "DOM-027 RUNS-064", from: RunStateScheduled, to: RunStateExpired},
		{rows: "DOM-028 RUNS-065", from: RunStateQueued, to: RunStateRunning},
		{rows: "DOM-029 RUNS-066", from: RunStateQueued, to: RunStateCanceled},
		{rows: "DOM-030 RUNS-067", from: RunStateQueued, to: RunStateExpired},
		{rows: "DOM-031 RUNS-068", from: RunStateRunning, to: RunStateWaiting},
		{rows: "DOM-032 RUNS-069", from: RunStateRunning, to: RunStatePaused},
		{rows: "DOM-033 RUNS-070", from: RunStateRunning, to: RunStateCompleted},
		{rows: "DOM-034 RUNS-071", from: RunStateRunning, to: RunStateFailed},
		{rows: "DOM-035 RUNS-072", from: RunStateRunning, to: RunStateTimedOut},
		{rows: "DOM-036 RUNS-073", from: RunStateRunning, to: RunStateCanceled},
		{rows: "DOM-037 RUNS-074", from: RunStateRunning, to: RunStateDeadLetter},
		{rows: "DOM-038 RUNS-075", from: RunStateRunning, to: RunStateQueued},
		{rows: "DOM-039 RUNS-076", from: RunStateWaiting, to: RunStateRunning},
		{rows: "DOM-040 RUNS-077", from: RunStateWaiting, to: RunStateTimedOut},
		{rows: "DOM-041 RUNS-078", from: RunStateWaiting, to: RunStateCanceled},
		{rows: "DOM-042 RUNS-079", from: RunStatePaused, to: RunStateQueued},
		{rows: "DOM-043 RUNS-080", from: RunStatePaused, to: RunStateCanceled},
		{rows: "DOM-055 snooze wake", from: RunStateWaiting, to: RunStateQueued},
		{rows: "RUNS-129 run timeout between retries", from: RunStateQueued, to: RunStateTimedOut},
		{rows: "RUNS-129 run timeout while paused", from: RunStatePaused, to: RunStateTimedOut},
	}
	for _, move := range moves {
		t.Run(move.rows+" "+string(move.from)+" to "+string(move.to), func(t *testing.T) {
			t.Parallel()
			got, err := TransitionRun(move.from, move.to, reasonFor(move.to))
			require.NoError(t, err)
			assert.Equal(t, move.to, got)
			require.NoError(t, CheckRunMove(move.from, move.to))
			assert.Contains(t, NextRunStates(move.from), move.to)
		})
	}
}

func TestFinalRunStatesNeverMove(t *testing.T) {
	t.Parallel()
	finals := []struct {
		rows  string
		state RunStateName
	}{
		{rows: "DOM-046 RUNS-081", state: RunStateCompleted},
		{rows: "DOM-047 RUNS-082", state: RunStateFailed},
		{rows: "DOM-048 RUNS-083", state: RunStateTimedOut},
		{rows: "DOM-049 RUNS-084", state: RunStateExpired},
		{rows: "DOM-050 RUNS-085", state: RunStateCanceled},
		{rows: "DOM-051 RUNS-086", state: RunStateDeadLetter},
	}
	for _, final := range finals {
		t.Run(final.rows+" "+string(final.state), func(t *testing.T) {
			t.Parallel()
			assert.True(t, final.state.IsFinal())
			assert.Empty(t, NextRunStates(final.state))
			for _, to := range glossaryRunStates {
				got, err := TransitionRun(final.state, to, reasonFor(to))
				requireInvalidMove(t, err, final.state, to)
				assert.Empty(t, got)
			}
		})
	}
}

func TestDOM044_RUNS087_WaitingMustResumeBeforeFinishing(t *testing.T) {
	t.Parallel()
	for _, to := range []RunStateName{RunStateCompleted, RunStateFailed} {
		_, err := TransitionRun(RunStateWaiting, to, reasonFor(to))
		requireInvalidMove(t, err, RunStateWaiting, to)
	}
}

func TestDOM045_DeadLetterIsNotReplayedInPlace(t *testing.T) {
	t.Parallel()
	_, err := TransitionRun(RunStateDeadLetter, RunStateQueued, FailureReasonNone)
	requireInvalidMove(t, err, RunStateDeadLetter, RunStateQueued)

	_, err = TransitionRun(RunStateDeadLetter, "replay_staged", FailureReasonNone)
	requireUnknownValue(t, err, "run_state")
}

func TestRUNS088_SkipsAndBackwardMovesRejected(t *testing.T) {
	t.Parallel()
	for _, move := range []runStateMove{
		{from: RunStateScheduled, to: RunStateRunning},
		{from: RunStateQueued, to: RunStateCompleted},
		{from: RunStateQueued, to: RunStateWaiting},
		{from: RunStateRunning, to: RunStateScheduled},
		{from: RunStatePaused, to: RunStateRunning},
	} {
		_, err := TransitionRun(move.from, move.to, reasonFor(move.to))
		requireInvalidMove(t, err, move.from, move.to)
	}
}

func TestDOM053_SelfMovesRejected(t *testing.T) {
	t.Parallel()
	for _, state := range glossaryRunStates {
		_, err := TransitionRun(state, state, reasonFor(state))
		requireInvalidMove(t, err, state, state)
	}
}

func TestDOM054_StartedRunsCannotExpire(t *testing.T) {
	t.Parallel()
	for _, from := range []RunStateName{RunStateRunning, RunStateWaiting, RunStatePaused} {
		_, err := TransitionRun(from, RunStateExpired, FailureReasonNone)
		requireInvalidMove(t, err, from, RunStateExpired)
	}
}

func TestDOM055_RUNS089_ExhaustiveMoveTable(t *testing.T) {
	t.Parallel()
	documented := documentedRunMoves(t)
	require.Len(t, glossaryRunStates, 11)
	require.Len(t, documented, 22)

	accepted, rejected := 0, 0
	for _, from := range glossaryRunStates {
		for _, to := range glossaryRunStates {
			err := CheckRunMove(from, to)
			if documented[runStateMove{from: from, to: to}] {
				require.NoError(t, err, "%s to %s", from, to)
				accepted++
				continue
			}
			requireInvalidMove(t, err, from, to)
			rejected++
		}
	}
	assert.Equal(t, 22, accepted)
	assert.Equal(t, 99, rejected)
}

func TestDOM059_IsFinal(t *testing.T) {
	t.Parallel()
	assertRunStatePredicate(t, RunStateName.IsFinal,
		RunStateCompleted, RunStateFailed, RunStateTimedOut, RunStateExpired, RunStateCanceled, RunStateDeadLetter)
	assert.False(t, RunStateName("bogus").IsFinal())
}

func TestDOM060_HoldsConcurrencySlot(t *testing.T) {
	t.Parallel()
	assertRunStatePredicate(t, RunStateName.HoldsConcurrencySlot, RunStateRunning)
}

func TestDOM061_IsFailure(t *testing.T) {
	t.Parallel()
	assertRunStatePredicate(t, RunStateName.IsFailure, RunStateFailed, RunStateTimedOut, RunStateDeadLetter)
}

func TestDOM062_IsDeadLetter(t *testing.T) {
	t.Parallel()
	assertRunStatePredicate(t, RunStateName.IsDeadLetter, RunStateDeadLetter)
}

func assertRunStatePredicate(t *testing.T, predicate func(RunStateName) bool, trueFor ...RunStateName) {
	t.Helper()
	want := map[RunStateName]bool{}
	for _, state := range trueFor {
		want[state] = true
	}
	for _, state := range glossaryRunStates {
		assert.Equal(t, want[state], predicate(state), "state %s", state)
	}
}

func TestDOM097_FailingMoveNeedsAReason(t *testing.T) {
	t.Parallel()
	for _, to := range []RunStateName{RunStateFailed, RunStateDeadLetter} {
		_, moveErr := TransitionRun(RunStateRunning, to, FailureReasonNone)
		pairErr := CheckRunFailureReason(to, FailureReasonNone)

		var fromMove, fromPair *InvalidFailureReasonError
		require.ErrorAs(t, moveErr, &fromMove)
		require.ErrorAs(t, pairErr, &fromPair)
		assert.Equal(t, fromPair, fromMove)
		assert.Equal(t, FailureReasonRequired, fromMove.Problem)
	}
}

func TestDOM098_ReasonDoesNotReopenDeadLetter(t *testing.T) {
	t.Parallel()
	for _, reason := range FailureReasons() {
		for _, to := range glossaryRunStates {
			_, err := TransitionRun(RunStateDeadLetter, to, reason)
			requireInvalidMove(t, err, RunStateDeadLetter, to)
		}
	}
}

func TestRUNS096_StateListMatchesGlossary(t *testing.T) {
	t.Parallel()
	assert.ElementsMatch(t, glossaryRunStates, RunStates())

	// A constant declared but left out of the list would slip past the check above.
	file, err := parser.ParseFile(token.NewFileSet(), "run_state.go", nil, 0)
	require.NoError(t, err)
	var declared []RunStateName
	ast.Inspect(file, func(node ast.Node) bool {
		spec, ok := node.(*ast.ValueSpec)
		if !ok {
			return true
		}
		if ident, ok := spec.Type.(*ast.Ident); !ok || ident.Name != "RunStateName" {
			return true
		}
		for _, value := range spec.Values {
			literal, ok := value.(*ast.BasicLit)
			require.True(t, ok, "a run state constant must be a string literal")
			text, err := strconv.Unquote(literal.Value)
			require.NoError(t, err)
			declared = append(declared, RunStateName(text))
		}
		return true
	})
	assert.ElementsMatch(t, glossaryRunStates, declared)
}

func TestDOM052_SkippedStatesRejected(t *testing.T) {
	t.Parallel()
	for _, move := range []runStateMove{
		{from: RunStateScheduled, to: RunStateRunning},
		{from: RunStateQueued, to: RunStateCompleted},
		{from: RunStateQueued, to: RunStateWaiting},
		{from: RunStatePaused, to: RunStateRunning},
	} {
		t.Run("DOM-052 "+string(move.from)+" to "+string(move.to), func(t *testing.T) {
			t.Parallel()
			requireInvalidMove(t, CheckRunMove(move.from, move.to), move.from, move.to)
		})
	}
}

func TestDOM057_RUNS090_UnknownStateInAMove(t *testing.T) {
	t.Parallel()
	for _, state := range []RunStateName{"", "bogus", "que\x00ued", "queued\x00", "executing"} {
		t.Run("DOM-057 RUNS-090 "+strconv.Quote(string(state)), func(t *testing.T) {
			t.Parallel()
			requireUnknownValue(t, CheckRunMove(state, RunStateQueued), "run_state")
			requireUnknownValue(t, CheckRunMove(RunStateQueued, state), "run_state")
			_, err := ParseRunState(string(state))
			requireUnknownValue(t, err, "run_state")
		})
	}
}

// FuzzDOM023_RunStateInput feeds the parser, the scanner, and the move check
// any pair of strings: each accepts a known state or returns a typed error.
func FuzzDOM023_RunStateInput(f *testing.F) {
	for _, state := range glossaryRunStates {
		f.Add(string(state), string(RunStateQueued))
	}
	f.Add("", "")
	f.Add("DROP TABLE job_runs", "executing")

	f.Fuzz(func(t *testing.T, from, to string) {
		parsed, err := ParseRunState(from)
		if err == nil {
			require.True(t, parsed.Valid())
		} else {
			requireUnknownValue(t, err, "run_state")
		}

		var scanned RunStateName
		require.Equal(t, err == nil, scanned.Scan(from) == nil)

		moveErr := CheckRunMove(RunStateName(from), RunStateName(to))
		if moveErr == nil {
			require.Contains(t, NextRunStates(RunStateName(from)), RunStateName(to))
		}
	})
}

func TestFinalRunStatesList(t *testing.T) {
	t.Parallel()
	assert.ElementsMatch(t, []RunStateName{
		RunStateCompleted, RunStateFailed, RunStateTimedOut,
		RunStateExpired, RunStateCanceled, RunStateDeadLetter,
	}, FinalRunStates())
}
