// Package coveragecheck validates the coverage matrices of the Strait v2 plan
// against each other and against the Go tests in this repository.
package coveragecheck

import (
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
)

// Rule names identify the check that produced a Problem.
const (
	RuleSections    = "sections"
	RuleRowFormat   = "row-format"
	RuleIDDuplicate = "id-duplicate"
	RuleIDPrefix    = "id-prefix"
	RuleIDRetired   = "id-retired"
	RuleSummary     = "summary"
	RuleIndex       = "index"
	RuleProof       = "proof"
	RuleProofID     = "proof-id"
	RuleOrphanID    = "orphan-id"
	RuleMissingTest = "missing-has-test"
	RulePartialNote = "partial-note"
	RuleNAReason    = "na-reason"
	RuleNAApproval  = "na-approval"
	RulePhase       = "phase"
	RuleQuestion    = "question"
	RuleUnmapped    = "unmapped"
	RuleStyle       = "style"
	RuleInput       = "input"
	RulePhaseEnd    = "phase-end"
)

// Rules lists every rule name, for the -skip flag and the usage text.
var Rules = []string{
	RuleSections, RuleRowFormat, RuleIDDuplicate, RuleIDPrefix, RuleIDRetired, RuleSummary,
	RuleIndex, RuleProof, RuleProofID, RuleOrphanID, RuleMissingTest, RulePartialNote,
	RuleNAReason, RuleNAApproval, RulePhase, RuleQuestion, RuleUnmapped, RuleStyle, RuleInput, RulePhaseEnd,
}

// Problem is one thing wrong with the matrices.
type Problem struct {
	Rule    string
	File    string
	Line    int
	Row     string
	Message string
}

// String formats a problem as `file:line [rule] message`.
func (p Problem) String() string {
	loc := p.File
	if p.Line > 0 {
		loc = fmt.Sprintf("%s:%d", p.File, p.Line)
	}
	if p.Row != "" {
		return fmt.Sprintf("%s [%s] %s: %s", loc, p.Rule, p.Row, p.Message)
	}
	return fmt.Sprintf("%s [%s] %s", loc, p.Rule, p.Message)
}

// rowID is the shape of a scenario ID, alone in its cell.
var rowID = regexp.MustCompile(`^[A-Z][A-Z0-9]*-\d+$`)

// redacted formats a problem as `file:line [rule] row`, with nothing read from a
// matrix cell: the message quotes cells, and so does the row of a malformed one.
func (p Problem) redacted() string {
	out := filepath.Base(p.File)
	if p.Line > 0 {
		out = fmt.Sprintf("%s:%d", out, p.Line)
	}
	out = fmt.Sprintf("%s [%s]", out, p.Rule)
	if rowID.MatchString(p.Row) {
		out += " " + p.Row
	}
	return out
}

// Options says where the matrices and the Go source are.
type Options struct {
	// CoverageDir holds the matrix files, README.md, and conventions.md.
	CoverageDir string
	// SrcDir is the Go module root that the Test column paths are relative to
	// (apps/strait).
	SrcDir string
	// QuestionsFile is the plan's open-questions.md. Empty means
	// <CoverageDir>/../v2/open-questions.md; a missing file is not an error.
	QuestionsFile string
	// CodeownersFile is the CODEOWNERS file of the plan repo. Empty means the
	// first of .github/CODEOWNERS, CODEOWNERS, docs/CODEOWNERS next to
	// CoverageDir.
	CodeownersFile string
	// Skip lists rule names whose problems are dropped.
	Skip []string
	// PhaseEnd names the phase that is closing. When set, every missing or
	// partial row of that phase or an earlier one is a problem.
	PhaseEnd string
}

// Result is the outcome of one Check.
type Result struct {
	Problems []Problem
	Matrices int
	Rows     int
}

// phases are the values the Phase column may hold.
var phases = map[string]bool{
	"P0": true, "P1": true, "P2": true, "P3": true, "P4": true, "P5": true, "P6": true,
	"P7": true, "P8": true, "P9": true, "G": true, "M1+": true, "M2": true, "M3": true,
}

// v2Changes are the values the v2 column may hold.
var v2Changes = map[string]bool{"stays": true, "changes": true, "new": true}

// requiredSections are the headings every matrix has, matched as a lower-case
// prefix of the heading text.
var requiredSections = []struct{ prefix, name string }{
	{"summary", "Summary"},
	{"dimensions", "Dimensions"},
	{"matrix", "Matrix"},
	{"gaps", "Gaps"},
	{"unmapped", "Unmapped tests"},
	{"retired", "Retired"},
	{"notes", "Notes"},
	{"open questions", "Open questions"},
}

// state is what the checks share while one Check runs.
type state struct {
	opts       Options
	matrices   []*Matrix
	owner      map[string]*Matrix
	prefixes   map[string]bool
	conv       map[string]bool
	convList   []string
	haveConv   bool
	questions  map[string]bool
	goIdx      *goIndex
	citedLines map[string][]citedLine
}

type citedLine struct {
	RowID string
	Line  int
}

// Check validates the matrices in opts.CoverageDir against the Go tests under
// opts.SrcDir and returns every problem, sorted by file, line, and rule.
//
//nolint:cyclop,gocognit,gocyclo,maintidx // reads the matrices, then runs each check in turn
func Check(opts Options) Result {
	st := &state{
		opts:       opts,
		owner:      map[string]*Matrix{},
		prefixes:   map[string]bool{},
		conv:       map[string]bool{},
		questions:  map[string]bool{},
		goIdx:      newGoIndex(opts.SrcDir),
		citedLines: map[string][]citedLine{},
	}
	var problems []Problem
	texts := map[string]string{}

	entries, err := os.ReadDir(opts.CoverageDir)
	if err != nil {
		return Result{Problems: []Problem{{Rule: RuleInput, File: opts.CoverageDir, Message: fmt.Sprintf("cannot read the coverage directory: %v", err)}}}
	}
	if info, serr := os.Stat(opts.SrcDir); serr != nil || !info.IsDir() {
		problems = append(problems, Problem{Rule: RuleInput, File: opts.SrcDir, Message: "the Go source root is not a readable directory"})
	}
	var readme *indexDoc
	var readmePath string
	for _, e := range entries {
		name := e.Name()
		if e.IsDir() || !strings.HasSuffix(name, ".md") {
			continue
		}
		path := filepath.Join(opts.CoverageDir, name)
		data, rerr := os.ReadFile(path)
		if rerr != nil {
			problems = append(problems, Problem{Rule: RuleInput, File: path, Message: fmt.Sprintf("cannot read the file: %v", rerr)})
			continue
		}
		text := string(data)
		texts[path] = text
		switch name {
		case "README.md":
			readmePath = path
			readme = parseIndex(path, text)
		case "conventions.md":
			st.convList = conventionPrefixes(text)
			st.haveConv = len(st.convList) > 0
		default:
			st.matrices = append(st.matrices, parseMatrix(strings.TrimSuffix(name, ".md"), path, text))
		}
	}
	sort.Slice(st.matrices, func(i, j int) bool { return st.matrices[i].Name < st.matrices[j].Name })

	st.collectQuestions()
	problems = append(problems, st.assignPrefixes()...)
	for _, m := range st.matrices {
		problems = append(problems, m.RowIssues...)
		problems = append(problems, st.checkSections(m)...)
		problems = append(problems, st.checkIDs(m)...)
		problems = append(problems, checkSummary(m)...)
		problems = append(problems, st.checkRowFields(m)...)
		problems = append(problems, st.checkQuestions(m)...)
	}
	st.indexCitations()
	for _, m := range st.matrices {
		problems = append(problems, st.checkProofs(m)...)
	}
	problems = append(problems, st.checkTestNames()...)
	problems = append(problems, st.checkUnmapped()...)
	problems = append(problems, st.checkNAApproval()...)
	problems = append(problems, st.checkPhaseEnd()...)
	if readme != nil {
		problems = append(problems, checkIndex(readmePath, readme, st.matrices)...)
	} else {
		problems = append(problems, Problem{Rule: RuleIndex, File: opts.CoverageDir, Message: "README.md (the index) is missing"})
	}
	for path, text := range texts {
		problems = append(problems, checkStyle(path, text)...)
	}

	rows := 0
	for _, m := range st.matrices {
		rows += len(m.Rows)
	}
	problems = dropSkipped(problems, opts.Skip)
	sortProblems(problems)
	return Result{Problems: problems, Matrices: len(st.matrices), Rows: rows}
}

func dropSkipped(problems []Problem, skip []string) []Problem {
	if len(skip) == 0 {
		return problems
	}
	skipped := map[string]bool{}
	for _, s := range skip {
		skipped[s] = true
	}
	out := problems[:0]
	for _, p := range problems {
		if !skipped[p.Rule] {
			out = append(out, p)
		}
	}
	return out
}

func sortProblems(problems []Problem) {
	sort.SliceStable(problems, func(i, j int) bool {
		a, b := problems[i], problems[j]
		if a.File != b.File {
			return a.File < b.File
		}
		if a.Line != b.Line {
			return a.Line < b.Line
		}
		if a.Rule != b.Rule {
			return a.Rule < b.Rule
		}
		return a.Message < b.Message
	})
}

var conventionTokenRe = regexp.MustCompile("`([A-Z][A-Z0-9]*)`")

// conventionPrefixes reads the prefix list from the "Each file has a prefix"
// bullet of conventions.md.
func conventionPrefixes(text string) []string {
	lines := strings.Split(text, "\n")
	for i, line := range lines {
		if !strings.Contains(line, "Each file has a prefix") {
			continue
		}
		var out []string
		for j := i; j < len(lines); j++ {
			if j > i && (strings.TrimSpace(lines[j]) == "" || strings.HasPrefix(lines[j], "- ")) {
				break
			}
			for _, sm := range conventionTokenRe.FindAllStringSubmatch(lines[j], -1) {
				out = append(out, sm[1])
			}
		}
		return out
	}
	return nil
}

func (st *state) collectQuestions() {
	for _, m := range st.matrices {
		for q := range m.Questions {
			st.questions[q] = true
		}
	}
	path := st.opts.QuestionsFile
	if path == "" {
		path = filepath.Join(st.opts.CoverageDir, "..", "v2", "open-questions.md")
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return
	}
	for _, q := range questionRe.FindAllString(string(data), -1) {
		st.questions[q] = true
	}
}
