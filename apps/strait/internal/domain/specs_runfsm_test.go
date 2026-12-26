package domain

import (
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"sort"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// specsDir is apps/strait/specs, seen from this package.
const specsDir = "../../specs"

// runFSMModule is the one TLA+ module that holds the run move table.
const runFSMModule = "common/RunFSM.tla"

// sharedModules are the modules a spec may link from common/, each with the way a spec shows it
// uses the table: a step check it applies and a property its main configuration checks.
// RunFSM is handled by the run-state checks of TestSpecsUseOneRunFSM; the others are checked by
// the pipeline loop of the same test.
var sharedModules = map[string]struct{ step, property string }{
	"RunFSM":        {"", "RunMovesLegal"},
	"PipelineFSM":   {"WfStep(", "WfMovesLegal"},
	"StepRunFSM":    {"SRStep(", "StepMovesLegal"},
	"StepFSM":       {"JournalStep(", "JournalMovesLegal"},
	"WaitFSM":       {"WaitStep(", "WaitMovesLegal"},
	"ApprovalFSM":   {"ApprovalStep(", "ApprovalMovesLegal"},
	"FailureReason": {"", ""},
}

// compensationWords were pipeline run states. The undo of a run is undo_state now, so no spec uses them.
var compensationWords = regexp.MustCompile(`"(compensating|compensated|compensation_failed)"`)

// specsWithOwnRunStates lists the specs whose quoted run-state word is not the state of a run
// row, with the reason. Every other spec that names a run state has to take the move table from
// RunFSM and check its steps against it.
var specsWithOwnRunStates = map[string]string{
	"auditgroup":   "an audit event waiting in the worker plane group commit queue, not runs.state",
	"db-admission": "an HTTP request waiting in the API admission line, not runs.state",
	"drain":        "an executor's local view of a ready event, not runs.state",
}

// runSteps are the step checks of RunFSM: one for each move table, and the lifted one.
var runSteps = []string{"RunStep(", "CodeFirstStep(", "PipelineStep(", "LiftedStep("}

var (
	tlaMovePair = regexp.MustCompile(`<<\s*"([a-z_]+)"\s*,\s*"([a-z_]+)"\s*>>`)
	// tlaStateWord is a word that names a run state and little else. running, waiting,
	// completed, failed and canceled are left out: webhook deliveries, requests, waiting nodes and
	// API key revokes use them too, and a spec that moves a run row names one of these as well.
	tlaStateWord  = regexp.MustCompile(`"(scheduled|queued|paused|timed_out|expired|dead_letter)"`)
	tlaExtends    = regexp.MustCompile(`(?m)^EXTENDS\s+([^\n]+)`)
	tlaStringWord = regexp.MustCompile(`"([a-z_]+)"`)
)

// tlaBlock returns the text of a definition from its name to the next blank line or
// the next definition at column 0, so a table is read without the prose around it.
func tlaBlock(t *testing.T, src, name string) string {
	t.Helper()
	start := regexp.MustCompile(`(?m)^` + regexp.QuoteMeta(name) + `\s*==`).FindStringIndex(src)
	require.NotNil(t, start, "%s is not defined", name)
	rest := src[start[0]:]
	end := regexp.MustCompile(`(?m)^\S`).FindAllStringIndex(rest, -1)
	if len(end) > 1 {
		return rest[:end[1][0]]
	}
	return rest
}

func readSpec(t *testing.T, rel string) string {
	t.Helper()
	body, err := os.ReadFile(filepath.Join(specsDir, rel))
	require.NoError(t, err, rel)
	return string(body)
}

// TestSpecsRunFSMMatchesDomain is the link that keeps every model honest about which
// run moves are legal: RunFSM.tla is compared with the table the code enforces.
func TestSpecsRunFSMMatchesDomain(t *testing.T) {
	t.Parallel()
	src := readSpec(t, runFSMModule)

	t.Run("RUNFSM-001 the states of the module are the states of the code", func(t *testing.T) {
		t.Parallel()
		words := tlaStringWord.FindAllStringSubmatch(tlaBlock(t, src, "RunStates"), -1)
		modelStates := make([]string, 0, len(words))
		for _, m := range words {
			modelStates = append(modelStates, m[1])
		}
		codeStates := make([]string, 0, len(RunStates()))
		for _, s := range RunStates() {
			codeStates = append(codeStates, string(s))
		}
		sort.Strings(modelStates)
		sort.Strings(codeStates)
		assert.Equal(t, codeStates, modelStates)
	})

	t.Run("RUNFSM-002 the moves of the module are the moves of the code", func(t *testing.T) {
		t.Parallel()
		model := map[runStateMove]bool{}
		for _, m := range tlaMovePair.FindAllStringSubmatch(tlaBlock(t, src, "RunMoves"), -1) {
			move := runStateMove{from: RunStateName(m[1]), to: RunStateName(m[2])}
			assert.False(t, model[move], "RunFSM lists %s -> %s twice", move.from, move.to)
			model[move] = true
		}

		code := map[runStateMove]bool{}
		for _, from := range RunStates() {
			for _, to := range NextRunStates(from) {
				code[runStateMove{from: from, to: to}] = true
			}
		}
		for move := range code {
			assert.True(t, model[move], "the code allows %s -> %s and RunFSM.tla does not", move.from, move.to)
		}
		for move := range model {
			assert.True(t, code[move], "RunFSM.tla allows %s -> %s and the code does not", move.from, move.to)
		}
		assert.Len(t, model, len(code))
	})

	t.Run("RUNFSM-003 the final states are the states with no move out", func(t *testing.T) {
		t.Parallel()
		// RunFSM derives FinalRunStates from RunMoves, so the check above covers it. This
		// pins the count the specs rely on: six states end a run and five do not.
		assert.Len(t, FinalRunStates(), 6)
		assert.Len(t, RunStates(), 11)
	})

	t.Run("RUNFSM-004 each kind has the moves the module gives it", func(t *testing.T) {
		t.Parallel()
		job := tlaPairs(t, src, "RunMoves")
		codeFirst := tlaPairs(t, src, "CodeFirstOnlyMoves")
		for move := range codeFirst {
			assert.False(t, job[move], "CodeFirstOnlyMoves repeats the job move %s -> %s", move[0], move[1])
		}
		for move := range job {
			codeFirst[move] = true
		}
		tables := map[RunKind]map[[2]string]bool{
			RunKindJob:      job,
			RunKindExternal: job,
			RunKindWorkflow: codeFirst,
			RunKindAgent:    codeFirst,
			RunKindPipeline: tlaPairs(t, src, "PipelineMoves"),
		}
		require.Len(t, tables, len(RunKinds()))
		for kind, model := range tables {
			code := map[[2]string]bool{}
			for _, from := range RunStates() {
				for _, to := range NextRunStatesOf(kind, from) {
					code[[2]string{string(from), string(to)}] = true
				}
			}
			comparePairs(t, "RunFSM.tla for "+string(kind), model, code)
		}
		assert.Equal(t, sortedStrings(RunStatesOf(RunKindPipeline)), tlaSet(t, src, "PipelineStates"))
	})

	t.Run("RUNFSM-005 the undo of the module is the undo of the code", func(t *testing.T) {
		t.Parallel()
		// The module writes none for the NULL the code holds as the empty string.
		word := func(s UndoState) string {
			if s == UndoNone {
				return "none"
			}
			return string(s)
		}
		all := append(UndoStates(), UndoNone)
		words := make([]string, 0, len(all))
		code := map[[2]string]bool{}
		for _, from := range all {
			words = append(words, word(from))
			for _, to := range undoMoves[from] {
				code[[2]string{word(from), word(to)}] = true
			}
		}
		assert.Equal(t, sortedStrings(words), tlaSet(t, src, "UndoStates"))
		comparePairs(t, "RunFSM.tla", tlaPairs(t, src, "UndoMoves"), code)
		assert.Equal(t, sortedStrings(undoneRunStates), tlaSet(t, src, "UndoneStates"))
	})
}

// TestSpecsUseOneRunFSM keeps a spec from carrying a move table of its own, and makes
// every spec that moves a run say so in a property its main configuration checks.
func TestSpecsUseOneRunFSM(t *testing.T) {
	t.Parallel()
	entries, err := os.ReadDir(specsDir)
	require.NoError(t, err)

	var specs []string
	for _, entry := range entries {
		if entry.IsDir() && entry.Name() != "common" {
			specs = append(specs, entry.Name())
		}
	}
	require.NotEmpty(t, specs)

	for _, dir := range specs {
		t.Run("RUNFSM-010 "+dir, func(t *testing.T) {
			t.Parallel()
			tlas, err := filepath.Glob(filepath.Join(specsDir, dir, "*.tla"))
			require.NoError(t, err)

			var own string
			for _, path := range tlas {
				info, lerr := os.Lstat(path)
				require.NoError(t, lerr)
				if info.Mode()&os.ModeSymlink == 0 {
					require.Empty(t, own, "%s holds more than one spec of its own", dir)
					own = path
					continue
				}
				// A symlink is only ever a shared module of common/.
				target, rerr := os.Readlink(path)
				require.NoError(t, rerr)
				module := strings.TrimSuffix(filepath.Base(path), ".tla")
				_, shared := sharedModules[module]
				assert.True(t, shared, "%s links a module that is not a shared module", path)
				assert.Equal(t, filepath.Join("..", "common", module+".tla"), target, "%s links a module other than the one of its name", path)
			}
			require.NotEmpty(t, own, "%s has no spec", dir)

			body, err := os.ReadFile(own)
			require.NoError(t, err)
			src := string(body)

			// No table of moves between run states outside RunFSM.
			for _, m := range tlaMovePair.FindAllStringSubmatch(src, -1) {
				from, to := RunStateName(m[1]), RunStateName(m[2])
				assert.False(t, from.Valid() && to.Valid(),
					"%s writes the move %s -> %s itself; EXTEND RunFSM and use one of its step checks", dir, from, to)
			}

			extended := map[string]bool{}
			for _, m := range tlaExtends.FindAllStringSubmatch(src, -1) {
				for name := range strings.SplitSeq(m[1], ",") {
					extended[strings.TrimSpace(name)] = true
				}
			}
			extends := extended["RunFSM"]

			name := strings.TrimSuffix(filepath.Base(own), ".tla")
			cfg, err := os.ReadFile(filepath.Join(specsDir, dir, name+".cfg"))
			require.NoError(t, err)

			// A spec that extends a pipeline module applies its step check and checks the
			// property in its main configuration.
			for module, use := range sharedModules {
				if module == "RunFSM" || use.step == "" || !extended[module] {
					continue
				}
				assert.Contains(t, src, use.step, "%s extends %s and checks no step against it", dir, module)
				assert.Regexp(t, `(?m)^`+use.property+`\s*==`, src, "%s must define %s", dir, use.property)
				assert.Regexp(t, `\b`+use.property+`\b`, string(cfg), "%s.cfg must check %s", name, use.property)
			}
			assert.Empty(t, compensationWords.FindString(src), "%s names a pipeline run state that does not exist", dir)

			if reason, own := specsWithOwnRunStates[dir]; own {
				assert.NotEmpty(t, reason)
				assert.False(t, extends, "%s is listed as having states of its own and also extends RunFSM", dir)
				return
			}
			if !extends {
				assert.Empty(t, tlaStateWord.FindString(src),
					"%s names a run state and does not extend RunFSM; extend it, or list the spec in specsWithOwnRunStates with the reason", dir)
				return
			}

			assert.True(t, slices.ContainsFunc(runSteps, func(step string) bool { return strings.Contains(src, step) }),
				"%s extends RunFSM and checks no step against it", dir)
			assert.Regexp(t, `(?m)^RunMovesLegal\s*==`, src, "%s must define RunMovesLegal", dir)

			assert.Regexp(t, `(?m)^\s*(PROPERTY|PROPERTIES)\b[^\n]*\bRunMovesLegal\b|(?m)^\s+[^\n]*\bRunMovesLegal\b`, string(cfg),
				"%s.cfg must check RunMovesLegal", name)
		})
	}

	t.Run("RUNFSM-011 the exemption list names specs that exist", func(t *testing.T) {
		t.Parallel()
		for dir := range specsWithOwnRunStates {
			assert.True(t, slices.Contains(specs, dir), "%s is listed but is not a spec", dir)
		}
	})
}
