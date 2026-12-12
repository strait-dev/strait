package domain

import (
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var (
	// runsMigration holds the CHECK constraints of the runs table.
	runsMigration = filepath.Join("..", "..", "migrations", "000004_runs.up.sql")

	sqlReasonList     = regexp.MustCompile(`runs_failure_reason_check CHECK \(\(failure_reason = ANY \(ARRAY\[([^\]]+)\]`)
	sqlReasonStates   = regexp.MustCompile(`runs_failure_reason_state_check CHECK \(\(\(state = ANY \(ARRAY\[([^\]]+)\]`)
	sqlCodeChanged    = regexp.MustCompile(`runs_code_changed_check CHECK \(\(\(failure_reason <> '([a-z_]+)'::text\) OR \(state = '([a-z_]+)'::text\)\)\)`)
	sqlQuotedWord     = regexp.MustCompile(`'([a-z_]+)'`)
	tlaRuleDefinition = regexp.MustCompile(`(?m)^RunReasonOK\(s, r\) ==`)
)

func sqlWords(list string) []string {
	words := sqlQuotedWord.FindAllStringSubmatch(list, -1)
	out := make([]string, 0, len(words))
	for _, m := range words {
		out = append(out, m[1])
	}
	sort.Strings(out)
	return out
}

// TestSpecsFailureReasonMatchesDomain ties FailureReason.tla, the Go rule and the CHECK
// constraints of the runs table to one another, so a reason added to one place and not the
// others fails here.
func TestSpecsFailureReasonMatchesDomain(t *testing.T) {
	t.Parallel()
	src := readSpec(t, "common/FailureReason.tla")

	codeReasons := sortedStrings(FailureReasons())
	runStates := tlaSet(t, src, "RunReasonStates")
	deadLetterOnly := tlaSet(t, src, "DeadLetterOnlyReasons")
	stepStates := tlaSet(t, src, "StepReasonStates")

	t.Run("FAILREASON-001 the reasons of the module are the reasons of the code", func(t *testing.T) {
		t.Parallel()
		assert.Equal(t, codeReasons, tlaSet(t, src, "FailureReasons"))
	})

	t.Run("FAILREASON-002 the module rule agrees with CheckRunFailureReason on every state and reason", func(t *testing.T) {
		t.Parallel()
		carrying := map[string]bool{}
		for _, s := range runStates {
			carrying[s] = true
		}
		onlyDeadLetter := map[string]bool{}
		for _, r := range deadLetterOnly {
			onlyDeadLetter[r] = true
		}

		for _, state := range RunStates() {
			reasons := append([]FailureReason{FailureReasonNone}, FailureReasons()...)
			for _, reason := range reasons {
				// RunReasonOK(s, r) in the module, read from the sets it is built from.
				var want bool
				if carrying[string(state)] {
					want = reason != FailureReasonNone &&
						(!onlyDeadLetter[string(reason)] || state == RunStateDeadLetter)
				} else {
					want = reason == FailureReasonNone
				}
				err := CheckRunFailureReason(state, reason)
				assert.Equal(t, want, err == nil, "CheckRunFailureReason(%s, %q) disagrees with RunReasonOK", state, reason)
			}
		}
		assert.Regexp(t, tlaRuleDefinition, src)
	})

	t.Run("FAILREASON-003 the module rule agrees with CheckStepFailureReason", func(t *testing.T) {
		t.Parallel()
		carrying := map[string]bool{}
		for _, s := range stepStates {
			carrying[s] = true
		}
		for _, state := range StepStates() {
			reasons := append([]FailureReason{FailureReasonNone}, FailureReasons()...)
			for _, reason := range reasons {
				want := carrying[string(state)] == (reason != FailureReasonNone)
				err := CheckStepFailureReason(state, reason)
				assert.Equal(t, want, err == nil, "CheckStepFailureReason(%s, %q) disagrees with StepReasonOK", state, reason)
			}
		}
	})

	t.Run("FAILREASON-004 the CHECK constraints of the runs table say the same", func(t *testing.T) {
		t.Parallel()
		body, err := os.ReadFile(runsMigration)
		require.NoError(t, err)
		sql := string(body)

		list := sqlReasonList.FindStringSubmatch(sql)
		require.NotNil(t, list, "runs_failure_reason_check is not in %s", runsMigration)
		assert.Equal(t, tlaSet(t, src, "FailureReasons"), sqlWords(list[1]), "runs_failure_reason_check")

		states := sqlReasonStates.FindStringSubmatch(sql)
		require.NotNil(t, states, "runs_failure_reason_state_check is not in %s", runsMigration)
		assert.Equal(t, runStates, sqlWords(states[1]), "runs_failure_reason_state_check")

		code := sqlCodeChanged.FindStringSubmatch(sql)
		require.NotNil(t, code, "runs_code_changed_check is not in %s", runsMigration)
		assert.Equal(t, []string{code[1]}, deadLetterOnly, "runs_code_changed_check reason")
		assert.Equal(t, "dead_letter", code[2], "runs_code_changed_check state")
	})
}
