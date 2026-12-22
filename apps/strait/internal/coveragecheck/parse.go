package coveragecheck

import (
	"bufio"
	"fmt"
	"math"
	"regexp"
	"strconv"
	"strings"
)

// The four status marks. They are written as escapes so this source stays
// free of emoji, and they are the only emoji a matrix may contain.
const (
	markCovered = "\u2705"
	markPartial = "\u26a0\ufe0f"
	markMissing = "\u274c"
	markNA      = "\u2796"
)

// statusMarks lists the marks in summary-table order.
var statusMarks = [...]string{markCovered, markPartial, markMissing, markNA}

// matrixColumns is the header of the Matrix table, in order.
var matrixColumns = [...]string{"ID", "Scenario", "Conditions", "Expected", "Phase", "v2", "Status", "Test"}

var (
	idRe        = regexp.MustCompile(`^([A-Z][A-Z0-9]*)-(\d+)$`)
	questionRe  = regexp.MustCompile(`\b[A-Z][A-Z0-9]*(?:-[A-Z][A-Z0-9]*)*-Q[A-Z]?\d+\b`)
	bulletQRe   = regexp.MustCompile(`^- \*\*([A-Z][A-Z0-9]*(?:-[A-Z][A-Z0-9]*)*-Q[A-Z]?\d+)\b`)
	countRowRe  = regexp.MustCompile(`^(\d+) / (\d+) \((\d+)%\)$`)
	totalRe     = regexp.MustCompile(`(?:Total scenarios|Rows): (\d+)`)
	retiredNRe  = regexp.MustCompile(`(?i:retired): (\d+)|\((\d+) retired\)|(\d+) retired`)
	pathRe      = regexp.MustCompile(`[A-Za-z0-9_.<>/-]+\.(?:go|tsx|ts|mjs|sql|sh|md)`)
	lineRe      = regexp.MustCompile(`:(\d+)`)
	groupRe     = regexp.MustCompile(`\(([a-z][a-z0-9, ]*)\)`)
	hasLetterRe = regexp.MustCompile(`[A-Za-z0-9]`)
)

// Row is one scenario row of a Matrix table.
type Row struct {
	ID         string
	Scenario   string
	Conditions string
	Expected   string
	Phase      string
	V2         string
	Status     string
	Test       string
	// Mark is the leading status mark, empty when the Status cell has none.
	Mark string
	// Note is the Status text after the mark.
	Note  string
	Line  int
	Cites []Cite
}

// Cite is one test location named in a row's Test cell.
type Cite struct {
	Path  string
	Lines []int
	Layer string
	// Planned marks a test that does not exist yet.
	Planned bool
	// External marks a test in another repository, which this tool cannot read.
	External bool
}

// RetiredRow is one row of a Retired table.
type RetiredRow struct {
	ID   string
	Line int
}

// Section is one `## ` section of a matrix file.
type Section struct {
	Title string
	// Line is the line number of the heading.
	Line  int
	Lines []string
}

// Summary is what a matrix's Summary section claims about its own rows.
type Summary struct {
	Found        bool
	Line         int
	HasCounts    bool
	Counts       map[string]int
	HasCoverage  bool
	CoverageNum  int
	CoverageDen  int
	CoveragePct  int
	HasTotal     bool
	Total        int
	HasRetired   bool
	Retired      int
	Phases       map[string]int
	PhasesLine   int
	V2           map[string]int
	V2Line       int
	FormatIssues []string
}

// Matrix is one parsed coverage matrix file.
type Matrix struct {
	Name           string
	Path           string
	Prefix         string
	HasH1          bool
	HasUpdated     bool
	Sections       []Section
	Rows           []Row
	Retired        []RetiredRow
	Summary        Summary
	Questions      map[string]bool
	QuestionBullet int
	// Problems found while parsing the Matrix table, as ready messages.
	RowIssues []Problem
}

type tableRow struct {
	Cells []string
	Line  int
}

// parseMatrix parses the text of one matrix file. Structure problems are
// returned by the checks, not here, so one bad file never stops the others.
func parseMatrix(name, path, text string) *Matrix {
	m := &Matrix{Name: name, Path: path, Questions: map[string]bool{}}
	m.splitSections(text)
	m.parseMatrixTable()
	m.parseRetired()
	m.parseSummary()
	m.parseQuestions()
	m.Prefix = dominantPrefix(m.Rows)
	return m
}

//nolint:gocognit // line parser of one document format, one case per shape
func (m *Matrix) splitSections(text string) {
	scanner := bufio.NewScanner(strings.NewReader(text))
	scanner.Buffer(make([]byte, 0, 64*1024), 8*1024*1024)
	var fence string
	var cur *Section
	lineNo := 0
	for scanner.Scan() {
		lineNo++
		line := scanner.Text()
		if f := fenceOf(line); f != "" {
			switch {
			case fence == "":
				fence = f
			case strings.HasPrefix(f, fence):
				fence = ""
			}
		}
		if fence == "" && strings.HasPrefix(line, "## ") {
			m.Sections = append(m.Sections, Section{Title: strings.TrimSpace(line[3:]), Line: lineNo})
			cur = &m.Sections[len(m.Sections)-1]
			continue
		}
		if cur == nil {
			if fence == "" && strings.HasPrefix(line, "# ") {
				m.HasH1 = true
			}
			if strings.HasPrefix(line, "_Last updated:") {
				m.HasUpdated = true
			}
			continue
		}
		cur.Lines = append(cur.Lines, line)
	}
}

// fenceOf returns the opening fence characters of a code fence line, or "".
func fenceOf(line string) string {
	t := strings.TrimLeft(line, " ")
	for _, f := range []string{"```", "~~~"} {
		if strings.HasPrefix(t, f) {
			return f
		}
	}
	return ""
}

// section returns the first section whose lower-cased title starts with
// prefix.
func (m *Matrix) section(prefix string) *Section {
	for i := range m.Sections {
		if strings.HasPrefix(strings.ToLower(m.Sections[i].Title), prefix) {
			return &m.Sections[i]
		}
	}
	return nil
}

func (s *Section) tableRows() []tableRow {
	var out []tableRow
	for i, line := range s.Lines {
		if !strings.HasPrefix(line, "|") {
			continue
		}
		cells := splitCells(line)
		if isSeparator(cells) {
			continue
		}
		out = append(out, tableRow{Cells: cells, Line: s.Line + 1 + i})
	}
	return out
}

// splitCells splits a markdown table line into trimmed cells, honoring `\|`.
func splitCells(line string) []string {
	const placeholder = "\x00"
	line = strings.ReplaceAll(line, `\|`, placeholder)
	line = strings.TrimSpace(line)
	line = strings.TrimPrefix(line, "|")
	line = strings.TrimSuffix(line, "|")
	parts := strings.Split(line, "|")
	for i, p := range parts {
		parts[i] = strings.TrimSpace(strings.ReplaceAll(p, placeholder, "|"))
	}
	return parts
}

func isSeparator(cells []string) bool {
	if len(cells) == 0 {
		return false
	}
	for _, c := range cells {
		if c == "" || strings.Trim(c, "-: ") != "" {
			return false
		}
	}
	return true
}

func (m *Matrix) parseMatrixTable() {
	sec := m.section("matrix")
	if sec == nil {
		return
	}
	headerSeen := false
	for _, tr := range sec.tableRows() {
		// A matrix may split its table under subheadings, each with its own
		// header row.
		if headerMatches(tr.Cells) {
			headerSeen = true
			continue
		}
		if !headerSeen {
			m.RowIssues = append(m.RowIssues, Problem{
				Rule: RuleRowFormat, File: m.Path, Line: tr.Line,
				Message: "the Matrix table header must be: " + strings.Join(matrixColumns[:], " | "),
			})
			return
		}
		if len(tr.Cells) != len(matrixColumns) {
			m.RowIssues = append(m.RowIssues, Problem{
				Rule: RuleRowFormat, File: m.Path, Line: tr.Line,
				Message: fmt.Sprintf("row has %d cells, want %d", len(tr.Cells), len(matrixColumns)),
			})
			continue
		}
		c := tr.Cells
		row := Row{
			ID: c[0], Scenario: c[1], Conditions: c[2], Expected: c[3], Phase: c[4],
			V2: c[5], Status: c[6], Test: c[7], Line: tr.Line,
		}
		if !idRe.MatchString(row.ID) {
			m.RowIssues = append(m.RowIssues, Problem{
				Rule: RuleRowFormat, File: m.Path, Line: tr.Line, Row: row.ID,
				Message: fmt.Sprintf("%q is not a scenario ID (PREFIX-NNN)", row.ID),
			})
			continue
		}
		row.Mark, row.Note = splitStatus(row.Status)
		row.Cites = parseCites(row.Test)
		m.Rows = append(m.Rows, row)
	}
}

func headerMatches(cells []string) bool {
	if len(cells) != len(matrixColumns) {
		return false
	}
	for i, c := range cells {
		if c != matrixColumns[i] {
			return false
		}
	}
	return true
}

// splitStatus splits a Status cell into its leading mark and the note after it.
func splitStatus(cell string) (mark, note string) {
	for _, mk := range statusMarks {
		if after, ok := strings.CutPrefix(cell, mk); ok {
			rest := strings.TrimSpace(after)
			return mk, strings.TrimSpace(strings.Trim(rest, ":,;.-"))
		}
	}
	return "", cell
}

// parseCites reads the Test cell: locations separated by semicolons, each
// `path:line (layer)` or `planned: path (layer)`.
//
//nolint:cyclop,gocognit,gocyclo // line parser of one document format, one case per shape
func parseCites(cell string) []Cite {
	cell = strings.ReplaceAll(cell, "`", "")
	var out []Cite
	for seg := range strings.SplitSeq(cell, ";") {
		seg = strings.TrimSpace(seg)
		low := strings.ToLower(seg)
		if seg == "" || seg == "-" || strings.HasPrefix(low, "none") {
			continue
		}
		c := Cite{Planned: strings.HasPrefix(low, "planned:")}
		for _, g := range groupRe.FindAllStringSubmatch(seg, -1) {
			for part := range strings.SplitSeq(g[1], ",") {
				part = strings.TrimSpace(part)
				switch part {
				case "planned":
					c.Planned = true
				case "unit", "integration", "e2e", "crash", "fuzz", "bench", "load", "loadtest", "sdk":
					if c.Layer == "" {
						c.Layer = part
					}
				}
			}
		}
		if strings.Contains(seg, "strait-dev/") || c.Layer == "sdk" {
			c.External = true
		}
		loc := pathRe.FindStringIndex(seg)
		if loc == nil {
			continue
		}
		c.Path = strings.TrimPrefix(seg[loc[0]:loc[1]], "apps/strait/")
		rest := seg[loc[1]:]
		if i := strings.Index(rest, " ("); i >= 0 {
			rest = rest[:i]
		}
		for _, lm := range lineRe.FindAllStringSubmatch(rest, -1) {
			n, err := strconv.Atoi(lm[1])
			if err == nil {
				c.Lines = append(c.Lines, n)
			}
		}
		out = append(out, c)
	}
	return out
}

func (m *Matrix) parseRetired() {
	sec := m.section("retired")
	if sec == nil {
		return
	}
	for _, tr := range sec.tableRows() {
		if len(tr.Cells) > 0 && idRe.MatchString(tr.Cells[0]) {
			m.Retired = append(m.Retired, RetiredRow{ID: tr.Cells[0], Line: tr.Line})
		}
	}
}

func (m *Matrix) parseQuestions() {
	sec := m.section("open questions")
	if sec == nil {
		return
	}
	for _, line := range sec.Lines {
		if sm := bulletQRe.FindStringSubmatch(line); sm != nil {
			m.Questions[sm[1]] = true
			m.QuestionBullet++
		}
	}
}

//nolint:cyclop,gocognit,gocyclo,maintidx // line parser of one document format, one case per shape
func (m *Matrix) parseSummary() {
	sec := m.section("summary")
	if sec == nil {
		return
	}
	s := &m.Summary
	s.Found = true
	s.Line = sec.Line
	for _, tr := range sec.tableRows() {
		if len(tr.Cells) != 5 || !startsWithDigit(tr.Cells[0]) {
			continue
		}
		counts := map[string]int{}
		ok := true
		for i, mk := range statusMarks {
			n, err := strconv.Atoi(tr.Cells[i])
			if err != nil {
				ok = false
				break
			}
			counts[mk] = n
		}
		cm := countRowRe.FindStringSubmatch(tr.Cells[4])
		if !ok || cm == nil {
			s.FormatIssues = append(s.FormatIssues, "the summary count row must read: covered | partial | missing | n/a | N / TOTAL (PCT%)")
			continue
		}
		s.HasCounts, s.Counts = true, counts
		s.HasCoverage = true
		s.CoverageNum, _ = strconv.Atoi(cm[1])
		s.CoverageDen, _ = strconv.Atoi(cm[2])
		s.CoveragePct, _ = strconv.Atoi(cm[3])
		s.Line = tr.Line
		break
	}
	for i, line := range sec.Lines {
		lineNo := sec.Line + 1 + i
		if tm := totalRe.FindStringSubmatch(line); tm != nil {
			s.HasTotal = true
			s.Total, _ = strconv.Atoi(tm[1])
			if rm := retiredNRe.FindStringSubmatch(line); rm != nil {
				s.HasRetired = true
				for _, g := range rm[1:] {
					if g != "" {
						s.Retired, _ = strconv.Atoi(g)
					}
				}
			}
		}
		switch {
		case strings.HasPrefix(line, "By phase:"):
			s.Phases, s.PhasesLine = parsePairs(line, s, lineNo)
		case strings.HasPrefix(line, "By v2"):
			s.V2, s.V2Line = parsePairs(line, s, lineNo)
		}
	}
}

func startsWithDigit(s string) bool {
	return s != "" && s[0] >= '0' && s[0] <= '9'
}

// parsePairs reads a By phase line (pairs separated by a middle dot or a
// comma) and a By v2 line.
func parsePairs(line string, s *Summary, lineNo int) (pairs map[string]int, atLine int) {
	_, rest, _ := strings.Cut(line, ":")
	rest = strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(rest), "."))
	out := map[string]int{}
	rest = strings.ReplaceAll(rest, "\u00b7", ",")
	for part := range strings.SplitSeq(rest, ",") {
		fields := strings.Fields(part)
		if len(fields) != 2 {
			s.FormatIssues = append(s.FormatIssues, fmt.Sprintf("line %d: cannot read %q as `name count`", lineNo, strings.TrimSpace(part)))
			continue
		}
		n, err := strconv.Atoi(fields[1])
		if err != nil {
			s.FormatIssues = append(s.FormatIssues, fmt.Sprintf("line %d: %q is not a count", lineNo, fields[1]))
			continue
		}
		if n > 0 {
			out[fields[0]] = n
		}
	}
	return out, lineNo
}

// dominantPrefix is the ID prefix most rows use, ties broken alphabetically.
func dominantPrefix(rows []Row) string {
	counts := map[string]int{}
	for i := range rows {
		r := &rows[i]
		if sm := idRe.FindStringSubmatch(r.ID); sm != nil {
			counts[sm[1]]++
		}
	}
	best, bestN := "", 0
	for p, n := range counts {
		if n > bestN || (n == bestN && p < best) {
			best, bestN = p, n
		}
	}
	return best
}

func idPrefix(id string) string {
	if sm := idRe.FindStringSubmatch(id); sm != nil {
		return sm[1]
	}
	return ""
}

// statusCounts counts rows per status mark.
func statusCounts(rows []Row) map[string]int {
	c := make(map[string]int, len(statusMarks))
	for i := range rows {
		r := &rows[i]
		c[r.Mark]++
	}
	return c
}

// coveragePercent mirrors the recount script: covered over rows minus n/a,
// rounded half to even.
func coveragePercent(covered, denominator int) int {
	if denominator <= 0 {
		return 0
	}
	return int(math.RoundToEven(float64(100*covered) / float64(denominator)))
}

func hasContent(s string) bool { return hasLetterRe.MatchString(s) }
