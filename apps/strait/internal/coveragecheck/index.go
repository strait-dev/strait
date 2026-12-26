package coveragecheck

import (
	"fmt"
	"regexp"
	"sort"
	"strconv"
	"strings"
)

var indexLinkRe = regexp.MustCompile(`^\[([a-z0-9-]+)\]\(([a-z0-9-]+)\.md\)$`)

// indexRow is one line of the README "By matrix" table.
type indexRow struct {
	File      string
	Line      int
	Rows      int
	Counts    [4]int
	Pct       int
	Questions int
	Phases    map[string]int
	PhaseText string
}

// phaseRow is one line of the README "By phase" table.
type phaseRow struct {
	Line     int
	Rows     int
	Covered  int
	WorkLeft int
}

// indexDoc is the parsed coverage README.
type indexDoc struct {
	Matrices   []indexRow
	Phases     map[string]phaseRow
	HasTotals  bool
	TotalsLine int
	Totals     struct {
		Rows      int
		Counts    [4]int
		Pct       int
		Questions int
	}
	// Issues are format problems found while parsing.
	Issues []Problem
}

func parseIndex(path, text string) *indexDoc {
	d := &indexDoc{Phases: map[string]phaseRow{}}
	m := &Matrix{Path: path}
	m.splitSections(text)
	d.parseTotals(path, m.section("totals"))
	d.parsePhases(path, m.section("by phase"))
	d.parseMatrices(path, m.section("by matrix"))
	return d
}

func atoiAll(cells []string) ([]int, bool) {
	out := make([]int, len(cells))
	for i, c := range cells {
		n, err := strconv.Atoi(strings.TrimSuffix(c, "%"))
		if err != nil {
			return nil, false
		}
		out[i] = n
	}
	return out, true
}

func (d *indexDoc) parseTotals(path string, sec *Section) {
	if sec == nil {
		d.Issues = append(d.Issues, Problem{Rule: RuleIndex, File: path, Message: `the index has no "Totals" section`})
		return
	}
	for _, tr := range sec.tableRows() {
		if len(tr.Cells) != 7 || !startsWithDigit(tr.Cells[0]) {
			continue
		}
		nums, ok := atoiAll(tr.Cells)
		if !ok {
			continue
		}
		d.HasTotals, d.TotalsLine = true, tr.Line
		d.Totals.Rows = nums[0]
		copy(d.Totals.Counts[:], nums[1:5])
		d.Totals.Pct = nums[5]
		d.Totals.Questions = nums[6]
		return
	}
	d.Issues = append(d.Issues, Problem{Rule: RuleIndex, File: path, Line: sec.Line, Message: "the Totals table has no count row"})
}

func (d *indexDoc) parsePhases(path string, sec *Section) {
	if sec == nil {
		d.Issues = append(d.Issues, Problem{Rule: RuleIndex, File: path, Message: `the index has no "By phase" section`})
		return
	}
	for _, tr := range sec.tableRows() {
		if len(tr.Cells) != 4 || tr.Cells[0] == "Phase" {
			continue
		}
		nums, ok := atoiAll(tr.Cells[1:])
		if !ok {
			d.Issues = append(d.Issues, Problem{Rule: RuleIndex, File: path, Line: tr.Line, Message: "the By phase row has a non-numeric count"})
			continue
		}
		d.Phases[tr.Cells[0]] = phaseRow{Line: tr.Line, Rows: nums[0], Covered: nums[1], WorkLeft: nums[2]}
	}
}

//nolint:gocognit // line parser of one document format, one case per shape
func (d *indexDoc) parseMatrices(path string, sec *Section) {
	if sec == nil {
		d.Issues = append(d.Issues, Problem{Rule: RuleIndex, File: path, Message: `the index has no "By matrix" section`})
		return
	}
	for _, tr := range sec.tableRows() {
		if len(tr.Cells) == 0 {
			continue
		}
		lm := indexLinkRe.FindStringSubmatch(tr.Cells[0])
		if lm == nil {
			continue
		}
		if len(tr.Cells) != 10 || lm[1] != lm[2] {
			d.Issues = append(d.Issues, Problem{Rule: RuleIndex, File: path, Line: tr.Line, Message: fmt.Sprintf("the By matrix row for %s must have 10 cells and a link that matches its name", lm[1])})
			continue
		}
		nums, ok := atoiAll([]string{tr.Cells[2], tr.Cells[3], tr.Cells[4], tr.Cells[5], tr.Cells[6], tr.Cells[7], tr.Cells[8]})
		if !ok {
			d.Issues = append(d.Issues, Problem{Rule: RuleIndex, File: path, Line: tr.Line, Message: fmt.Sprintf("the By matrix row for %s has a non-numeric count", lm[1])})
			continue
		}
		row := indexRow{File: lm[1], Line: tr.Line, Rows: nums[0], Pct: nums[5], Questions: nums[6], PhaseText: tr.Cells[9]}
		copy(row.Counts[:], nums[1:5])
		row.Phases = map[string]int{}
		for part := range strings.SplitSeq(tr.Cells[9], ",") {
			fields := strings.Fields(part)
			if len(fields) != 2 {
				continue
			}
			if n, err := strconv.Atoi(fields[1]); err == nil {
				row.Phases[fields[0]] = n
			}
		}
		d.Matrices = append(d.Matrices, row)
	}
}

// checkIndex compares the README index with the matrices.
func checkIndex(path string, d *indexDoc, matrices []*Matrix) []Problem {
	problems := append([]Problem(nil), d.Issues...)
	byName := map[string]*Matrix{}
	for _, m := range matrices {
		byName[m.Name] = m
	}
	listed := map[string]bool{}
	for _, row := range d.Matrices {
		if listed[row.File] {
			problems = append(problems, Problem{Rule: RuleIndex, File: path, Line: row.Line, Message: row.File + " is listed twice"})
			continue
		}
		listed[row.File] = true
		m, ok := byName[row.File]
		if !ok {
			problems = append(problems, Problem{Rule: RuleIndex, File: path, Line: row.Line, Message: row.File + ".md is listed but the file does not exist"})
			continue
		}
		problems = append(problems, compareIndexRow(path, row, m)...)
	}
	for _, m := range matrices {
		if !listed[m.Name] {
			problems = append(problems, Problem{Rule: RuleIndex, File: path, Message: m.Name + ".md is not listed in the index"})
		}
	}
	problems = append(problems, compareTotals(path, d, matrices)...)
	problems = append(problems, comparePhases(path, d, matrices)...)
	return problems
}

func compareIndexRow(path string, row indexRow, m *Matrix) []Problem {
	var problems []Problem
	add := func(what string, got, want any) {
		problems = append(problems, Problem{
			Rule: RuleIndex, File: path, Line: row.Line,
			Message: fmt.Sprintf("%s: %s is %v in the index but %v in %s.md", row.File, what, got, want, m.Name),
		})
	}
	counts := statusCounts(m.Rows)
	if row.Rows != len(m.Rows) {
		add("rows", row.Rows, len(m.Rows))
	}
	for i, mk := range statusMarks {
		if row.Counts[i] != counts[mk] {
			add(markName(mk)+" count", row.Counts[i], counts[mk])
		}
	}
	if want := coveragePercent(counts[markCovered], len(m.Rows)-counts[markNA]); row.Pct != want {
		add("coverage percent", row.Pct, want)
	}
	if row.Questions != m.QuestionBullet {
		add("open questions", row.Questions, m.QuestionBullet)
	}
	if want := phaseCounts(m.Rows); !equalCounts(row.Phases, want) {
		add("rows by phase", row.PhaseText, formatCounts(want, ", "))
	}
	return problems
}

func compareTotals(path string, d *indexDoc, matrices []*Matrix) []Problem {
	if !d.HasTotals {
		return nil
	}
	var rows, questions int
	var counts [4]int
	for _, m := range matrices {
		rows += len(m.Rows)
		questions += m.QuestionBullet
		c := statusCounts(m.Rows)
		for i, mk := range statusMarks {
			counts[i] += c[mk]
		}
	}
	var problems []Problem
	add := func(what string, got, want any) {
		problems = append(problems, Problem{
			Rule: RuleIndex, File: path, Line: d.TotalsLine,
			Message: fmt.Sprintf("totals: %s is %v in the index but %v across the matrices", what, got, want),
		})
	}
	if d.Totals.Rows != rows {
		add("rows", d.Totals.Rows, rows)
	}
	for i, mk := range statusMarks {
		if d.Totals.Counts[i] != counts[i] {
			add(markName(mk)+" count", d.Totals.Counts[i], counts[i])
		}
	}
	if want := coveragePercent(counts[0], rows-counts[3]); d.Totals.Pct != want {
		add("coverage percent", d.Totals.Pct, want)
	}
	if d.Totals.Questions != questions {
		add("open questions", d.Totals.Questions, questions)
	}
	return problems
}

//nolint:gocognit // one comparison per column of the phase table
func comparePhases(path string, d *indexDoc, matrices []*Matrix) []Problem {
	rows := map[string]int{}
	covered := map[string]int{}
	for _, m := range matrices {
		for i := range m.Rows {
			r := &m.Rows[i]
			rows[r.Phase]++
			if r.Mark == markCovered {
				covered[r.Phase]++
			}
		}
	}
	var problems []Problem
	phases := make([]string, 0, len(rows))
	for p := range rows {
		phases = append(phases, p)
	}
	sort.Strings(phases)
	for _, p := range phases {
		pr, ok := d.Phases[p]
		if !ok {
			problems = append(problems, Problem{Rule: RuleIndex, File: path, Message: fmt.Sprintf("by phase: phase %s has %d rows but is not in the index", p, rows[p])})
			continue
		}
		if pr.Rows != rows[p] {
			problems = append(problems, Problem{Rule: RuleIndex, File: path, Line: pr.Line, Message: fmt.Sprintf("by phase: %s rows is %d in the index but %d across the matrices", p, pr.Rows, rows[p])})
		}
		if pr.Covered != covered[p] {
			problems = append(problems, Problem{Rule: RuleIndex, File: path, Line: pr.Line, Message: fmt.Sprintf("by phase: %s covered is %d in the index but %d across the matrices", p, pr.Covered, covered[p])})
		}
		if want := rows[p] - covered[p]; pr.WorkLeft != want {
			problems = append(problems, Problem{Rule: RuleIndex, File: path, Line: pr.Line, Message: fmt.Sprintf("by phase: %s work left is %d in the index but %d across the matrices", p, pr.WorkLeft, want)})
		}
	}
	for p, pr := range d.Phases {
		if _, ok := rows[p]; !ok {
			problems = append(problems, Problem{Rule: RuleIndex, File: path, Line: pr.Line, Message: fmt.Sprintf("by phase: phase %s is in the index but no matrix row has it", p)})
		}
	}
	return problems
}

func phaseCounts(rows []Row) map[string]int {
	out := map[string]int{}
	for i := range rows {
		r := &rows[i]
		out[r.Phase]++
	}
	return out
}

func equalCounts(a, b map[string]int) bool {
	if len(a) != len(b) {
		return false
	}
	for k, v := range a {
		if b[k] != v {
			return false
		}
	}
	return true
}

func formatCounts(c map[string]int, sep string) string {
	keys := make([]string, 0, len(c))
	for k := range c {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	parts := make([]string, 0, len(keys))
	for _, k := range keys {
		parts = append(parts, fmt.Sprintf("%s %d", k, c[k]))
	}
	return strings.Join(parts, sep)
}

func markName(mark string) string {
	switch mark {
	case markCovered:
		return "covered"
	case markPartial:
		return "partial"
	case markMissing:
		return "missing"
	case markNA:
		return "not applicable"
	default:
		return "unmarked"
	}
}
