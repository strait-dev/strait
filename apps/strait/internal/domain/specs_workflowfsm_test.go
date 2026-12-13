package domain

import (
	"sort"
	"testing"

	"github.com/stretchr/testify/assert"
)

// tlaSet reads the quoted words of a definition, sorted.
func tlaSet(t *testing.T, src, name string) []string {
	t.Helper()
	words := tlaStringWord.FindAllStringSubmatch(tlaBlock(t, src, name), -1)
	out := make([]string, 0, len(words))
	for _, m := range words {
		out = append(out, m[1])
	}
	sort.Strings(out)
	return out
}

// tlaPairs reads the moves of a definition, failing on a pair listed twice.
func tlaPairs(t *testing.T, src, name string) map[[2]string]bool {
	t.Helper()
	out := map[[2]string]bool{}
	for _, m := range tlaMovePair.FindAllStringSubmatch(tlaBlock(t, src, name), -1) {
		pair := [2]string{m[1], m[2]}
		assert.False(t, out[pair], "%s lists %s -> %s twice", name, pair[0], pair[1])
		out[pair] = true
	}
	return out
}

func comparePairs(t *testing.T, module string, model, code map[[2]string]bool) {
	t.Helper()
	for move := range code {
		assert.True(t, model[move], "the code allows %s -> %s and %s does not", move[0], move[1], module)
	}
	for move := range model {
		assert.True(t, code[move], "%s allows %s -> %s and the code does not", module, move[0], move[1])
	}
}

func sortedStrings[T ~string](in []T) []string {
	out := make([]string, 0, len(in))
	for _, s := range in {
		out = append(out, string(s))
	}
	sort.Strings(out)
	return out
}

// TestSpecsWorkflowFSMsMatchDomain keeps the three shared workflow modules equal to the
// tables the code holds: the workflow run, the step run row and the journal step.
func TestSpecsWorkflowFSMsMatchDomain(t *testing.T) {
	t.Parallel()

	t.Run("WFFSM-001 the workflow run states, moves and ends are those of the code", func(t *testing.T) {
		t.Parallel()
		src := readSpec(t, "common/WorkflowFSM.tla")

		states := make([]WorkflowRunStatus, 0, len(validWorkflowTransitions))
		code := map[[2]string]bool{}
		for from, tos := range validWorkflowTransitions {
			states = append(states, from)
			for _, to := range tos {
				code[[2]string{string(from), string(to)}] = true
			}
		}
		assert.Equal(t, sortedStrings(states), tlaSet(t, src, "WfStates"))
		comparePairs(t, "WorkflowFSM.tla", tlaPairs(t, src, "WfMoves"), code)

		// The switch of ValidateWorkflowTransition is a second copy of the table.
		for _, from := range states {
			for _, to := range states {
				err := ValidateWorkflowTransition(from, to)
				assert.Equal(t, code[[2]string{string(from), string(to)}], err == nil,
					"ValidateWorkflowTransition(%s, %s) disagrees with validWorkflowTransitions", from, to)
			}
		}

		var terminal []WorkflowRunStatus
		for _, s := range states {
			if s.IsTerminal() {
				terminal = append(terminal, s)
			}
		}
		assert.Equal(t, sortedStrings(terminal), tlaSet(t, src, "TerminalWfStates"))
	})

	t.Run("WFFSM-002 the step run states, moves and ends are those of the code", func(t *testing.T) {
		t.Parallel()
		src := readSpec(t, "common/StepRunFSM.tla")

		states := make([]StepRunStatus, 0, len(validStepTransitions))
		code := map[[2]string]bool{}
		for from, tos := range validStepTransitions {
			states = append(states, from)
			for _, to := range tos {
				code[[2]string{string(from), string(to)}] = true
			}
		}
		assert.Equal(t, sortedStrings(states), tlaSet(t, src, "SRStates"))
		comparePairs(t, "StepRunFSM.tla", tlaPairs(t, src, "SRMoves"), code)

		for _, from := range states {
			for _, to := range states {
				err := ValidateStepTransition(from, to)
				assert.Equal(t, code[[2]string{string(from), string(to)}], err == nil,
					"ValidateStepTransition(%s, %s) disagrees with validStepTransitions", from, to)
			}
		}

		reopens := map[[2]string]bool{}
		for from := range validStepReopens {
			reopens[[2]string{string(from), string(StepPending)}] = true
		}
		comparePairs(t, "StepRunFSM.tla", tlaPairs(t, src, "SRReopens"), reopens)
		for _, from := range states {
			_, listed := validStepReopens[from]
			assert.Equal(t, listed, ValidateStepReopen(from) == nil,
				"ValidateStepReopen(%s) disagrees with validStepReopens", from)
		}

		// FinalSRStates is derived from SRMoves; the code's own end test must agree.
		for _, s := range states {
			assert.Equal(t, len(validStepTransitions[s]) == 0, s.IsTerminal(),
				"StepRunStatus(%s).IsTerminal disagrees with the move table", s)
		}
	})

	t.Run("WFFSM-003 the journal step states and moves are those of the code", func(t *testing.T) {
		t.Parallel()
		src := readSpec(t, "common/StepFSM.tla")

		code := map[[2]string]bool{}
		for from, tos := range stepMoves {
			for _, to := range tos {
				code[[2]string{string(from), string(to)}] = true
			}
		}
		assert.Equal(t, sortedStrings(StepStates()), tlaSet(t, src, "StepStates"))
		comparePairs(t, "StepFSM.tla", tlaPairs(t, src, "StepMoves"), code)

		for _, s := range StepStates() {
			assert.Equal(t, len(stepMoves[s]) == 0, s.IsFinal(), "StepState(%s).IsFinal", s)
		}
	})
}
