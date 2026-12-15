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
	// runRulesMigrations holds the function run_rules_hold, which the CHECK of the runs table calls. The
	// last file that matches is the one in force.
	runRulesMigrations = filepath.Join("..", "..", "migrations", "*_run_rules*.up.sql")

	sqlReasonList     = regexp.MustCompile(`failure_reason NOT IN \(([^)]+)\)`)
	sqlReasonStates   = regexp.MustCompile(`ELSIF state NOT IN \(([^)]+)\)`)
	sqlCodeChanged    = regexp.MustCompile(`failure_reason = '([a-z_]+)' AND state <> '([a-z_]+)'`)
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

// TestSpecsFailureReasonMatchesDomain ties FailureReason.tla, the Go rule and the rules
// of the runs table to one another, so a reason added to one place and not the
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

	t.Run("FAILREASON-004 the rules of the runs table say the same", func(t *testing.T) {
		t.Parallel()
		files, err := filepath.Glob(runRulesMigrations)
		require.NoError(t, err)
		require.NotEmpty(t, files, "no file matches %s", runRulesMigrations)
		file := files[len(files)-1]
		body, err := os.ReadFile(file)
		require.NoError(t, err)
		sql := string(body)

		list := sqlReasonList.FindStringSubmatch(sql)
		require.NotNil(t, list, "the failure reasons are not in %s", file)
		assert.Equal(t, tlaSet(t, src, "FailureReasons"), sqlWords(list[1]), "failure reasons")

		states := sqlReasonStates.FindStringSubmatch(sql)
		require.NotNil(t, states, "the states with a reason are not in %s", file)
		assert.Equal(t, runStates, sqlWords(states[1]), "states with a reason")

		code := sqlCodeChanged.FindStringSubmatch(sql)
		require.NotNil(t, code, "the reason of dead letters only is not in %s", file)
		assert.Equal(t, []string{code[1]}, deadLetterOnly, "reason of dead letters only")
		assert.Equal(t, "dead_letter", code[2], "state of that reason")
	})
}
