package store

import (
	"testing"

	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

// Every CTE in a run statement costs the statement the setup of its table and fires that table's
// statement triggers whether or not it writes a row, so a statement carries an effect only when
// some row of it can have it. These tests fix that contract for the claim, the batch and the
// move statements.

func TestRunClaimEffectsCarryOnlyWhatAMoveIntoRunningWrites(t *testing.T) {
	effects := RunClaimEffects("$9::interval")
	for _, want := range []string{"run_timeline", "run_slot_take", "run_attempt_open", "changed AS NOT MATERIALIZED"} {
		require.Contains(t, effects, want)
	}
	for _, absent := range []string{"child_ended", "run_slot_release", "run_attempt_close", "run_wait_close", "run_chain", "run_step_advance"} {
		require.NotContains(t, effects, absent, "a claim leaves queued for running and ends nothing")
	}
}

func TestRunMoveEffectsDropTheStartOfARunOnlyWhenNothingStarts(t *testing.T) {
	into := runMoveEffects(RunNoLease, true)
	require.Equal(t, RunMoveEffects(RunNoLease), into, "the public form is the full form")
	require.Contains(t, into, "run_slot_take")
	require.Contains(t, into, "run_attempt_open")

	other := runMoveEffects(RunNoLease, false)
	require.NotContains(t, other, "run_slot_take")
	require.NotContains(t, other, "run_attempt_open")
	for _, kept := range []string{"child_ended", "run_slot_release", "run_attempt_close", "run_wait_close", "run_chain", "run_step_advance"} {
		require.Contains(t, other, kept)
	}
}

func TestRunBatchShapeNamesTheEffectsSomeMoveHas(t *testing.T) {
	plain := runMoveRow{move: &RunMove{To: domain.RunStateCompleted}}
	into := runMoveRow{move: &RunMove{To: domain.RunStateRunning}}
	circuit := runMoveRow{move: &RunMove{To: domain.RunStateFailed, ClosedCircuit: "https://e.example"}}
	costed := runMoveRow{move: &RunMove{To: domain.RunStateCompleted, CostOwed: &RunCostOwed{}}}

	for _, tc := range []struct {
		name       string
		rows       []runMoveRow
		deliveries runDeliveryRows
		want       int
	}{
		{"plain", []runMoveRow{plain}, nil, 0},
		{"into running", []runMoveRow{plain, into}, nil, runBatchIntoRunning},
		{"circuit", []runMoveRow{circuit}, nil, runBatchCircuits},
		{"cost", []runMoveRow{costed}, nil, runBatchCosts},
		{"deliveries", []runMoveRow{plain}, runDeliveryRows{{}}, runBatchDeliveries},
		{
			"all", []runMoveRow{into, circuit, costed}, runDeliveryRows{{}},
			runBatchDeliveries | runBatchCircuits | runBatchCosts | runBatchIntoRunning,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, runBatchShape(tc.rows, tc.deliveries))
		})
	}
}

func TestRunBatchStatementsWriteOnlyTheEffectsOfTheirShape(t *testing.T) {
	markers := map[int]string{
		runBatchDeliveries:  "run_deliveries AS",
		runBatchCircuits:    "run_circuits AS",
		runBatchCosts:       "run_costs AS",
		runBatchIntoRunning: "run_slot_take AS",
	}
	for shape, statement := range runBatchStatements {
		for bit, marker := range markers {
			if shape&bit != 0 {
				require.Contains(t, statement, marker, "shape %d", shape)
			} else {
				require.NotContains(t, statement, marker, "shape %d", shape)
			}
		}
		if shape&runBatchDeliveries == 0 {
			require.NotContains(t, statement, "$2", "shape %d names no parameter it does not take", shape)
		}
	}
}
