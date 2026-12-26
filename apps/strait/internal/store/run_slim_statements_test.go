package store

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

// Every CTE in a run statement costs the statement the setup of its table and fires that table's
// statement triggers whether or not it writes a row, so a statement carries an effect only when
// some row of it can have it. These tests fix that contract for the claim, the batch and the
// move statements.

func TestRunClaimEffectsCarryOnlyWhatAMoveIntoRunningWrites(t *testing.T) {
	t.Parallel()
	effects := RunClaimEffects("$9::interval")
	for _, want := range []string{"run_timeline", "run_slot_take", "run_attempt_open", "changed AS NOT MATERIALIZED"} {
		require.Contains(t, effects, want)
	}
	for _, absent := range []string{"child_ended", "run_slot_release", "run_attempt_close", "run_wait_close", "run_step_advance"} {
		require.NotContains(t, effects, absent, "a claim leaves queued for running and ends nothing")
	}
}

func TestRunMoveEffectsDropTheStartOfARunOnlyWhenNothingStarts(t *testing.T) {
	t.Parallel()
	into := runMoveEffects(RunNoLease, true)
	require.Equal(t, RunMoveEffects(RunNoLease), into, "the public form is the full form")
	require.Contains(t, into, "run_slot_take")
	require.Contains(t, into, "run_attempt_open")

	other := runMoveEffects(RunNoLease, false)
	require.NotContains(t, other, "run_slot_take")
	require.NotContains(t, other, "run_attempt_open")
	for _, kept := range []string{"child_ended", "run_slot_release", "run_attempt_close", "run_wait_close", "run_step_advance"} {
		require.Contains(t, other, kept)
	}
}

func TestDB161_RunBatchShapeNamesTheEffectsSomeMoveHas(t *testing.T) {
	t.Parallel()
	plain := runMoveRow{move: &RunMove{To: domain.RunStatePaused, Claim: 1}}
	ends := runMoveRow{move: &RunMove{To: domain.RunStateCompleted, Claim: 1}}
	into := runMoveRow{move: &RunMove{To: domain.RunStateRunning}}
	circuit := runMoveRow{move: &RunMove{To: domain.RunStateFailed, ClosedCircuit: "https://e.example", Claim: 1}}
	requeue := runMoveRow{move: &RunMove{To: domain.RunStateQueued, Silence: &RunSilence{}}}
	unfenced := runMoveRow{move: &RunMove{To: domain.RunStateTimedOut}}
	answered := runMoveRow{move: &RunMove{To: domain.RunStateCompleted, Claim: 1, Task: &AnsweredTask{}}}

	for _, tc := range []struct {
		name string
		rows []runMoveRow
		want int
	}{
		{"plain", []runMoveRow{plain, requeue}, 0},
		{"into running", []runMoveRow{plain, into}, runBatchIntoRunning},
		{"circuit", []runMoveRow{circuit}, runBatchCircuits | runBatchEndings},
		{"ends a run", []runMoveRow{plain, ends}, runBatchEndings},
		{"answered task", []runMoveRow{answered}, runBatchEndings | runBatchTasks},
		{"names no claim", []runMoveRow{plain, unfenced}, runBatchEndings | runBatchUnfenced},
		{
			"all",
			[]runMoveRow{into, circuit, ends, unfenced, answered},
			runBatchShapes - 1,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			require.Equal(t, tc.want, runBatchShape(tc.rows))
		})
	}
}

func TestDB161_RunBatchStatementsWriteOnlyTheEffectsOfTheirShape(t *testing.T) {
	t.Parallel()
	markers := map[int]string{
		runBatchCircuits:    "run_circuits AS",
		runBatchEndings:     "run_charged AS",
		runBatchIntoRunning: "run_slot_take AS",
		runBatchUnfenced:    "late_claims AS",
		runBatchTasks:       "closed_tasks AS",
	}
	for shape, statement := range runBatchStatements {
		for bit, marker := range markers {
			if shape&bit != 0 {
				require.Contains(t, statement, marker, "shape %d", shape)
			} else {
				require.NotContains(t, statement, marker, "shape %d", shape)
			}
		}
		require.NotContains(t, statement, "$2", "shape %d takes the moves and nothing else", shape)
		require.Equal(t, shape&runBatchEndings != 0, strings.Contains(statement, "run_job_webhooks AS"),
			"shape %d: an end sends the webhook of its job", shape)
	}
}
