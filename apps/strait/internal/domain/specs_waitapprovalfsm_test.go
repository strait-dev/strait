package domain

import (
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The waits of runs and the approvals have no Go move table: each statement that moves one guards
// itself in its WHERE. These tests derive the two tables from those statements and compare them
// with specs/common/WaitFSM.tla and ApprovalFSM.tla, so a new statement that makes another move,
// or that forgets its guard, fails here before a model can miss it.

// codeRoots are the directories, seen from this package, whose statements move rows.
var codeRoots = []string{"..", "../../cmd", "../../migrations"}

// statementEnd ends the text of one statement: the end of its Go string, of its SQL statement, its
// RETURNING list, or a line that closes the CTE it is in.
var statementEnd = regexp.MustCompile("`|;|\\bRETURNING\\b|(?m)^\\s*\\),?\\s*$")

var (
	// goFuncName names the function, or the constant of a const block, a statement is in.
	goFuncName = regexp.MustCompile(`(?m)^(?:func (?:\([^)]*\) )?(\w+)\(|(?:const|var) (\w+)|\t(\w+) += )`)
	// goJoin is a Go expression spliced into a raw string: "` + name + `". The statement goes on
	// after it.
	goJoin = regexp.MustCompile("`\\s*\\+[^`\\n]*\\+\\s*`")
)

// movingStatement is one UPDATE that sets the state column of a table.
type movingStatement struct {
	where, function string
	target          string // a quoted literal, or the parameter that names it
	guarded         bool
}

// movingStatements finds every UPDATE of table that sets column, outside tests and the v1
// migrations. guard is the condition on the state the statement moves from.
func movingStatements(t *testing.T, table, column string, guard *regexp.Regexp) []movingStatement {
	t.Helper()
	update := regexp.MustCompile(`(?i)\bUPDATE\s+` + table + `\b`)
	set := regexp.MustCompile(`(?:\bSET|,)\s*(?:\w+\.)?` + column + `\s*=\s*('[a-z_]+'|\$\d+|\w+\.` + column + `)`)
	var out []movingStatement
	for _, root := range codeRoots {
		err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if d.IsDir() {
				if d.Name() == "v1" || d.Name() == "testdata" {
					return filepath.SkipDir
				}
				return nil
			}
			name := d.Name()
			if strings.HasSuffix(name, "_test.go") || !strings.HasSuffix(name, ".go") && !strings.HasSuffix(name, ".up.sql") {
				return nil
			}
			body, err := os.ReadFile(path)
			if err != nil {
				return err
			}
			src := goJoin.ReplaceAllString(string(body), " ")
			for _, at := range update.FindAllStringIndex(src, -1) {
				rest := src[at[1]:]
				if end := statementEnd.FindStringIndex(rest); end != nil {
					rest = rest[:end[0]]
				}
				m := set.FindStringSubmatch(rest)
				if m == nil {
					continue
				}
				function := ""
				if funcs := goFuncName.FindAllStringSubmatch(src[:at[0]], -1); len(funcs) > 0 {
					function = strings.Join(funcs[len(funcs)-1][1:], "")
				}
				line := strings.Count(src[:at[0]], "\n") + 1
				out = append(out, movingStatement{
					where:    filepath.ToSlash(path) + ":" + strconv.Itoa(line),
					function: function,
					target:   strings.Trim(m[1], "'"),
					guarded:  guard.MatchString(rest),
				})
			}
			return nil
		})
		require.NoError(t, err)
	}
	return out
}

// checkConstraintStates reads the states a CHECK constraint of the migrations allows, from the
// last migration that defines it.
func checkConstraintStates(t *testing.T, constraint string) []string {
	t.Helper()
	paths, err := filepath.Glob("../../migrations/*.up.sql")
	require.NoError(t, err)
	sort.Strings(paths)
	define := regexp.MustCompile(`(?s)` + constraint + `\s+CHECK\s*\((.*?)\)\)?,?\s*\n`)
	var last string
	for _, path := range paths {
		body, err := os.ReadFile(path)
		require.NoError(t, err)
		if m := define.FindStringSubmatch(string(body)); m != nil {
			last = m[1]
		}
	}
	require.NotEmpty(t, last, "no migration defines %s", constraint)
	matches := regexp.MustCompile(`'([a-z_]+)'`).FindAllStringSubmatch(last, -1)
	states := make([]string, 0, len(matches))
	for _, m := range matches {
		states = append(states, m[1])
	}
	sort.Strings(states)
	return states
}

// TestSpecsWaitApprovalFSMsMatchCode keeps WaitFSM.tla and ApprovalFSM.tla equal to the moves the
// statements of the code make.
func TestSpecsWaitApprovalFSMsMatchCode(t *testing.T) {
	t.Parallel()

	t.Run("WAITFSM-001 the wait states are those of the code and of the table", func(t *testing.T) {
		t.Parallel()
		src := readSpec(t, "common/WaitFSM.tla")
		states := EventTriggerStatuses()
		sort.Strings(states)
		assert.Equal(t, states, tlaSet(t, src, "WaitStates"))
		assert.Equal(t, states, checkConstraintStates(t, "run_waits_status_check"))
	})

	t.Run("WAITFSM-002 every statement that ends a wait makes a move of WaitMoves from waiting", func(t *testing.T) {
		t.Parallel()
		src := readSpec(t, "common/WaitFSM.tla")
		// The statements whose target is a parameter, with what they may set. Each is checked
		// by hand when it is listed: the test cannot read the value from the statement.
		parameterised := map[string]string{
			// Guarded by status = $6. Its one caller outside tests, the cancel of a wait by the
			// API (api.Server.cancelEventTrigger), passes waiting -> canceled.
			"moveEventTrigger": "canceled",
		}
		// Statements that move a wait without the guard, with the reason they may.
		unguarded := map[string]string{
			// No caller outside tests; reported, since a caller would move a final wait.
			"UpdateEventTriggerStatus": "no caller outside tests",
		}
		code := map[[2]string]bool{}
		statements := movingStatements(t, "run_waits", "status",
			regexp.MustCompile(`(?:\w+\.)?status\s*=\s*('waiting'|\$\d+)`))
		require.NotEmpty(t, statements)
		for _, s := range statements {
			if reason, ok := unguarded[s.function]; ok {
				assert.NotEmpty(t, reason)
				continue
			}
			assert.True(t, s.guarded, "%s (%s) moves a wait without status = 'waiting' in its WHERE", s.where, s.function)
			target := s.target
			if strings.HasPrefix(target, "$") {
				listed, ok := parameterised[s.function]
				if !assert.True(t, ok, "%s (%s) sets the status of a wait from a parameter; list what it may set", s.where, s.function) {
					continue
				}
				target = listed
			}
			code[[2]string{"waiting", target}] = true
		}
		comparePairs(t, "WaitFSM.tla", tlaPairs(t, src, "WaitMoves"), code)
	})

	t.Run("APPRFSM-001 the approval states are those of the code and of the table", func(t *testing.T) {
		t.Parallel()
		src := readSpec(t, "common/ApprovalFSM.tla")
		assert.Equal(t, approvalStateConstants(t), tlaSet(t, src, "ApprovalStates"))
		assert.Equal(t, approvalStateConstants(t), checkConstraintStates(t, "approvals_state_check"))
	})

	t.Run("APPRFSM-002 every statement that ends an approval makes a move of ApprovalMoves from pending", func(t *testing.T) {
		t.Parallel()
		src := readSpec(t, "common/ApprovalFSM.tla")
		var ends []string
		for _, s := range approvalStateConstants(t) {
			if s != "pending" {
				ends = append(ends, s)
			}
		}
		// The statements whose target is a parameter, with what they may set: DecideApproval
		// the verdict of a person, EndApprovals what approvals.Service.FireTimers decides.
		parameterised := map[string][]string{
			"DecideApproval": {"approved", "rejected"},
			"EndApprovals":   {"approved", "rejected", "expired", "canceled"},
		}
		code := map[[2]string]bool{}
		statements := movingStatements(t, "approvals", "state",
			regexp.MustCompile(`\b(?:\w+\.)?state\s*=\s*'pending'`))
		require.NotEmpty(t, statements)
		for _, s := range statements {
			assert.True(t, s.guarded, "%s (%s) moves an approval without state = 'pending' in its WHERE", s.where, s.function)
			targets := []string{s.target}
			if strings.HasPrefix(s.target, "$") || strings.Contains(s.target, ".") {
				listed, ok := parameterised[s.function]
				if !assert.True(t, ok, "%s (%s) sets the state of an approval from a parameter; list what it may set", s.where, s.function) {
					continue
				}
				targets = listed
			}
			for _, target := range targets {
				assert.Contains(t, ends, target, "%s (%s) sets an approval to a state that is no end", s.where, s.function)
				code[[2]string{"pending", target}] = true
			}
		}
		comparePairs(t, "ApprovalFSM.tla", tlaPairs(t, src, "ApprovalMoves"), code)
	})
}

// approvalStateConstants reads the State constants of internal/approvals, which cannot be
// imported here: it imports this package.
func approvalStateConstants(t *testing.T) []string {
	t.Helper()
	body, err := os.ReadFile("../approvals/approvals.go")
	require.NoError(t, err)
	matches := regexp.MustCompile(`(?m)^\s*State[A-Z]\w*\s*=\s*"([a-z_]+)"`).FindAllStringSubmatch(string(body), -1)
	states := make([]string, 0, len(matches))
	for _, m := range matches {
		states = append(states, m[1])
	}
	require.NotEmpty(t, states, "internal/approvals defines no State constants")
	sort.Strings(states)
	return states
}
