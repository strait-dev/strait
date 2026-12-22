package coveragecheck

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
)

var testRefRe = regexp.MustCompile(`([A-Za-z0-9_./-]+_test\.go):(\d+)`)

func (st *state) checkSections(m *Matrix) []Problem {
	var out []Problem
	if !m.HasH1 || !m.HasUpdated {
		out = append(out, Problem{Rule: RuleSections, File: m.Path, Line: 1, Message: `missing header: the file needs a "# ..." title and a "_Last updated:" line before the first section`})
	}
	for _, req := range requiredSections {
		if m.section(req.prefix) == nil {
			out = append(out, Problem{Rule: RuleSections, File: m.Path, Message: fmt.Sprintf("missing the %q section", req.name)})
		}
	}
	if sec := m.section("matrix"); sec != nil && len(m.Rows) == 0 && len(m.RowIssues) == 0 {
		out = append(out, Problem{Rule: RuleSections, File: m.Path, Line: sec.Line, Message: "the Matrix section has no rows"})
	}
	return out
}

func (st *state) checkIDs(m *Matrix) []Problem {
	var out []Problem
	check := func(line int, id, what string) {
		p := idPrefix(id)
		if p == m.Prefix {
			return
		}
		switch other := st.owner[p]; {
		case other != nil && other != m:
			out = append(out, Problem{Rule: RuleIDPrefix, File: m.Path, Line: line, Row: id, Message: fmt.Sprintf("the %sprefix %s belongs to %s.md, not to this file (prefix %s)", what, p, other.Name, m.Prefix)})
		case st.haveConv && !st.conv[p]:
			out = append(out, Problem{Rule: RuleIDPrefix, File: m.Path, Line: line, Row: id, Message: fmt.Sprintf("the %sprefix %s is not in the list in conventions.md", what, p)})
		}
	}
	first := map[string]int{}
	for i := range m.Rows {
		r := &m.Rows[i]
		if line, dup := first[r.ID]; dup {
			out = append(out, Problem{Rule: RuleIDDuplicate, File: m.Path, Line: r.Line, Row: r.ID, Message: fmt.Sprintf("duplicate ID, first used on line %d", line)})
			continue
		}
		first[r.ID] = r.Line
		check(r.Line, r.ID, "")
	}
	retired := map[string]int{}
	for _, r := range m.Retired {
		if line, dup := retired[r.ID]; dup {
			out = append(out, Problem{Rule: RuleIDDuplicate, File: m.Path, Line: r.Line, Row: r.ID, Message: fmt.Sprintf("retired twice, first on line %d", line)})
			continue
		}
		retired[r.ID] = r.Line
		check(r.Line, r.ID, "retired ID ")
		if line, live := first[r.ID]; live {
			out = append(out, Problem{Rule: RuleIDRetired, File: m.Path, Line: line, Row: r.ID, Message: fmt.Sprintf("is retired on line %d and must not be used again", r.Line)})
		}
	}
	return out
}

// assignPrefixes finds the prefix each matrix owns (the one most of its rows
// use) and collects every prefix in play. A matrix may hold rows of a second
// prefix only when no other file owns it, as e2e-and-load holds LOAD rows.
func (st *state) assignPrefixes() []Problem {
	var out []Problem
	for _, p := range st.convList {
		st.conv[p] = true
		st.prefixes[p] = true
	}
	for _, m := range st.matrices {
		for i := range m.Rows {
			r := &m.Rows[i]
			st.prefixes[idPrefix(r.ID)] = true
		}
		if m.Prefix == "" {
			continue
		}
		if other, taken := st.owner[m.Prefix]; taken {
			out = append(out, Problem{Rule: RuleIDPrefix, File: m.Path, Message: fmt.Sprintf("prefix %s is already the main prefix of %s.md", m.Prefix, other.Name)})
			continue
		}
		st.owner[m.Prefix] = m
		if st.haveConv && !st.conv[m.Prefix] {
			out = append(out, Problem{Rule: RuleIDPrefix, File: m.Path, Message: fmt.Sprintf("prefix %s is not in the list in conventions.md", m.Prefix)})
		}
	}
	return out
}

//nolint:cyclop,gocognit,gocyclo,maintidx // one comparison per line of the summary
func checkSummary(m *Matrix) []Problem {
	s := &m.Summary
	if !s.Found {
		return nil
	}
	var out []Problem
	add := func(line int, format string, args ...any) {
		if line == 0 {
			line = s.Line
		}
		out = append(out, Problem{Rule: RuleSummary, File: m.Path, Line: line, Message: fmt.Sprintf(format, args...)})
	}
	for _, issue := range s.FormatIssues {
		add(0, "%s", issue)
	}
	counts := statusCounts(m.Rows)
	if !s.HasCounts {
		add(0, "the Summary section has no count table")
	} else {
		for _, mk := range statusMarks {
			if s.Counts[mk] != counts[mk] {
				add(0, "the summary says %d %s but the rows have %d", s.Counts[mk], markName(mk), counts[mk])
			}
		}
		denominator := len(m.Rows) - counts[markNA]
		if s.CoverageNum != counts[markCovered] || s.CoverageDen != denominator {
			add(0, "the summary coverage reads %d / %d but the rows give %d / %d", s.CoverageNum, s.CoverageDen, counts[markCovered], denominator)
		}
		if want := coveragePercent(counts[markCovered], denominator); s.CoveragePct != want {
			add(0, "the summary coverage percent is %d%% but the rows give %d%%", s.CoveragePct, want)
		}
	}
	if !s.HasTotal {
		add(0, `the Summary section has no "Total scenarios: N" line`)
	} else if s.Total != len(m.Rows) {
		add(0, "the summary says %d total scenarios but the matrix has %d rows", s.Total, len(m.Rows))
	}
	if s.HasRetired && s.Retired != len(m.Retired) {
		add(0, "the summary says %d retired but the Retired table has %d", s.Retired, len(m.Retired))
	}
	if s.Phases == nil {
		add(0, `the Summary section has no "By phase:" line`)
	} else if want := phaseCounts(m.Rows); !equalCounts(s.Phases, want) {
		add(s.PhasesLine, "By phase reads %q but the rows give %q", formatCounts(s.Phases, " | "), formatCounts(want, " | "))
	}
	if s.V2 == nil {
		add(0, `the Summary section has no "By v2:" line`)
	} else if want := v2Counts(m.Rows); !equalCounts(s.V2, want) {
		add(s.V2Line, "By v2 reads %q but the rows give %q", formatCounts(s.V2, " | "), formatCounts(want, " | "))
	}
	return out
}

func v2Counts(rows []Row) map[string]int {
	out := map[string]int{}
	for i := range rows {
		r := &rows[i]
		out[r.V2]++
	}
	return out
}

// checkRowFields checks the Phase, v2, and Status cells of every row.
func (st *state) checkRowFields(m *Matrix) []Problem {
	var out []Problem
	for i := range m.Rows {
		r := &m.Rows[i]
		add := func(rule, format string, args ...any) {
			out = append(out, Problem{Rule: rule, File: m.Path, Line: r.Line, Row: r.ID, Message: fmt.Sprintf(format, args...)})
		}
		if !phases[r.Phase] {
			add(RulePhase, "phase %q is not one of P0 to P9, G, M1+, M2, M3", r.Phase)
		}
		if !v2Changes[r.V2] {
			add(RuleRowFormat, "v2 column %q must be stays, changes, or new", r.V2)
		}
		switch r.Mark {
		case "":
			add(RuleRowFormat, "the Status cell %q does not start with one of the four status marks", r.Status)
		case markPartial:
			if !hasPartialNote(*r) {
				add(RulePartialNote, `a partial row needs a note that names what is missing: text after the mark, or a "gap:" note in the Test cell`)
			}
		case markNA:
			if !hasNAReason(*r) {
				add(RuleNAReason, `a not-applicable row needs a reason: text after the mark, or "unreachable:" or "not reachable" in the Expected cell`)
			}
		}
	}
	return out
}

// hasPartialNote reports whether a partial row says what is missing: a note
// after the mark, or a "gap:" note in the Test cell.
func hasPartialNote(r Row) bool {
	if hasContent(r.Note) {
		return true
	}
	low := strings.ToLower(r.Test)
	if _, after, ok := strings.Cut(low, "gap:"); ok {
		return hasContent(after)
	}
	return false
}

// hasNAReason reports whether a not-applicable row says why: a note after the
// mark, or an "unreachable" phrase in the row's own cells.
func hasNAReason(r Row) bool {
	if hasContent(r.Note) {
		return true
	}
	for _, cell := range []string{r.Scenario, r.Conditions, r.Expected, r.Test} {
		low := strings.ToLower(cell)
		if strings.Contains(low, "unreachable") || strings.Contains(low, "not reachable") || strings.Contains(low, "not applicable") {
			return true
		}
	}
	return false
}

// checkQuestions checks that every question ID a row names is defined.
func (st *state) checkQuestions(m *Matrix) []Problem {
	var out []Problem
	for i := range m.Rows {
		r := &m.Rows[i]
		seen := map[string]bool{}
		for _, cell := range []string{r.Conditions, r.Expected, r.Status, r.Test} {
			for _, q := range questionRe.FindAllString(cell, -1) {
				if seen[q] || st.questions[q] {
					continue
				}
				seen[q] = true
				out = append(out, Problem{Rule: RuleQuestion, File: m.Path, Line: r.Line, Row: r.ID, Message: fmt.Sprintf("names open question %s, which is not in a matrix's Open questions or in open-questions.md", q)})
			}
		}
	}
	return out
}

// indexCitations builds the map from a Go test file to the lines that rows
// cite in it.
func (st *state) indexCitations() {
	for _, m := range st.matrices {
		for i := range m.Rows {
			r := &m.Rows[i]
			for _, c := range realCites(*r) {
				for _, line := range c.Lines {
					st.citedLines[c.Path] = append(st.citedLines[c.Path], citedLine{RowID: r.ID, Line: line})
				}
			}
		}
	}
}

// realCites are the cites that point at Go tests that exist today.
func realCites(r Row) []Cite {
	var out []Cite
	for _, c := range r.Cites {
		if !c.Planned && !c.External && strings.HasSuffix(c.Path, ".go") {
			out = append(out, c)
		}
	}
	return out
}

// otherCites are the cites of tests that are not Go tests of this module: those of another
// repository, and the TypeScript tests of this one.
func otherCites(r Row) []Cite {
	var out []Cite
	for _, c := range r.Cites {
		if !c.Planned && (c.External || isScriptTest(c.Path)) {
			out = append(out, c)
		}
	}
	return out
}

func isScriptTest(path string) bool {
	for _, end := range []string{".test.ts", ".test.tsx", ".spec.ts", ".test.mjs"} {
		if strings.HasSuffix(path, end) {
			return true
		}
	}
	return false
}

// otherProblem says what is wrong with a cite of otherCites. The tests of another repository cannot
// be read here. A TypeScript test is a path from the repository root, two folders above the module.
func (st *state) otherProblem(c Cite) string {
	if len(c.Lines) == 0 {
		return fmt.Sprintf("cites %s without a line number", c.Path)
	}
	if c.External {
		return ""
	}
	data, err := os.ReadFile(filepath.Join(st.goIdx.root, "..", "..", filepath.FromSlash(c.Path)))
	if errors.Is(err, fs.ErrNotExist) {
		return fmt.Sprintf("cites %s, which does not exist in the repository", c.Path)
	}
	if err != nil {
		return fmt.Sprintf("cites %s, which cannot be read: %v", c.Path, err)
	}
	last := strings.Count(strings.TrimSuffix(string(data), "\n"), "\n") + 1
	for _, line := range c.Lines {
		if line > last {
			return fmt.Sprintf("%s:%d is after the end of the file", c.Path, line)
		}
	}
	return ""
}

// checkProofs checks that every covered row names a real test, and that a row proven by Go tests
// alone names one that carries its ID.
func (st *state) checkProofs(m *Matrix) []Problem {
	var out []Problem
	for i := range m.Rows {
		r := &m.Rows[i]
		if r.Mark != markCovered {
			continue
		}
		add := func(rule, format string, args ...any) {
			out = append(out, Problem{Rule: rule, File: m.Path, Line: r.Line, Row: r.ID, Message: fmt.Sprintf(format, args...)})
		}
		others, cites := otherCites(*r), realCites(*r)
		if len(others)+len(cites) == 0 {
			add(RuleProof, "a covered row must name a test as file:line, and this Test cell names none")
			continue
		}
		for _, c := range others {
			if problem := st.otherProblem(c); problem != "" {
				add(RuleProof, "%s", problem)
			}
		}
		resolved, carries := st.checkGoCites(r.ID, cites, add)
		// Only a Go test has to carry the ID, so another test may be the one that proves the row.
		if resolved && !carries && len(others) == 0 {
			add(RuleProofID, "no cited test carries the ID in its name or its subtest names (%s)", citeList(cites))
		}
	}
	return out
}

// checkGoCites reports each cite that does not reach a Go test. It returns whether any cite does,
// and whether any test it reaches carries the ID.
func (st *state) checkGoCites(id string, cites []Cite, add func(rule, format string, args ...any)) (resolved, carries bool) {
	for _, c := range cites {
		f, err := st.goIdx.file(c.Path)
		if errors.Is(err, fs.ErrNotExist) {
			add(RuleProof, "cites %s, which does not exist under the Go source root", c.Path)
			continue
		}
		if err != nil {
			add(RuleProof, "cites %s, which cannot be read: %v", c.Path, err)
			continue
		}
		if len(c.Lines) == 0 {
			add(RuleProof, "cites %s without a line number", c.Path)
			continue
		}
		for _, line := range c.Lines {
			fn, ok := f.funcAt(line)
			inTable := !ok && f.declCarries(line, id)
			if !ok && !inTable {
				add(RuleProof, "%s:%d is not inside a test function", c.Path, line)
				continue
			}
			resolved = true
			carries = carries || inTable || carriesID(f, fn, id)
		}
	}
	return resolved, carries
}

func citeList(cites []Cite) string {
	parts := make([]string, 0, len(cites))
	for _, c := range cites {
		for _, l := range c.Lines {
			parts = append(parts, fmt.Sprintf("%s:%d", c.Path, l))
		}
	}
	if len(parts) == 0 {
		return "no lines"
	}
	return strings.Join(parts, ", ")
}

// checkTestNames checks every scenario ID found in a Go test name against the
// rows, and marks rows that say "missing" while a test already names them.
//
//nolint:cyclop,gocognit,gocyclo,maintidx // one problem per way the document can be wrong
func (st *state) checkTestNames() []Problem {
	prefixes := make([]string, 0, len(st.prefixes))
	for p := range st.prefixes {
		prefixes = append(prefixes, p)
	}
	sort.Strings(prefixes)
	hits, err := st.goIdx.scanTestIDs(prefixes)
	var out []Problem
	if err != nil {
		out = append(out, Problem{Rule: RuleInput, File: st.opts.SrcDir, Message: err.Error()})
	}
	rows := map[string]Row{}
	rowFile := map[string]*Matrix{}
	retired := map[string]bool{}
	for _, m := range st.matrices {
		for i := range m.Rows {
			r := &m.Rows[i]
			if _, dup := rows[r.ID]; !dup {
				rows[r.ID], rowFile[r.ID] = *r, m
			}
		}
		for _, r := range m.Retired {
			retired[r.ID] = true
		}
	}
	named := map[string]testIDHit{}
	seen := map[string]bool{}
	for _, h := range hits {
		loc := filepath.Join(st.opts.SrcDir, filepath.FromSlash(h.File))
		key := fmt.Sprintf("%s:%d:%s", h.File, h.Line, h.ID)
		if seen[key] {
			continue
		}
		seen[key] = true
		_, isRow := rows[h.ID]
		switch {
		case isRow:
			if _, ok := named[h.ID]; !ok {
				named[h.ID] = h
			}
		case retired[h.ID]:
			out = append(out, Problem{Rule: RuleOrphanID, File: loc, Line: h.Line, Row: h.ID, Message: "a test names a retired scenario ID"})
		default:
			out = append(out, Problem{Rule: RuleOrphanID, File: loc, Line: h.Line, Row: h.ID, Message: "a test names a scenario ID that has no row in any matrix"})
		}
	}
	for id, h := range named {
		r := rows[id]
		if r.Mark == markMissing {
			m := rowFile[id]
			out = append(out, Problem{Rule: RuleMissingTest, File: m.Path, Line: r.Line, Row: id, Message: fmt.Sprintf("is marked missing but %s:%d names it; update the row", filepath.Join(st.opts.SrcDir, filepath.FromSlash(h.File)), h.Line)}) //nolint:nilaway // rowFile has every row id
		}
	}
	return out
}

// checkUnmapped checks the Unmapped sections: a test listed there must not be
// cited by a row, and a section that claims every test is cited must be right.
func (st *state) checkUnmapped() []Problem {
	var out []Problem
	for _, m := range st.matrices {
		sec := m.section("unmapped")
		if sec == nil {
			continue
		}
		for i, line := range sec.Lines {
			lineNo := sec.Line + 1 + i
			for _, sm := range testRefRe.FindAllStringSubmatch(line, -1) {
				path := strings.TrimPrefix(sm[1], "apps/strait/")
				n := atoiOrZero(sm[2])
				if id := st.citingRow(path, n); id != "" {
					out = append(out, Problem{Rule: RuleUnmapped, File: m.Path, Line: lineNo, Message: fmt.Sprintf("%s:%d is listed as unmapped but row %s cites it", path, n, id)})
				}
			}
		}
		out = append(out, st.checkNoneClaim(m, sec)...)
	}
	return out
}

func atoiOrZero(s string) int {
	n := 0
	for _, r := range s {
		n = n*10 + int(r-'0')
	}
	return n
}

// citingRow returns the ID of a row that cites the test containing line.
func (st *state) citingRow(path string, line int) string {
	lo, hi := line, line
	if f, err := st.goIdx.file(path); err == nil {
		if fn, ok := f.funcAt(line); ok {
			lo, hi = fn.Start, fn.End
		}
	}
	for _, c := range st.citedLines[path] {
		if c.Line >= lo && c.Line <= hi {
			return c.RowID
		}
	}
	return ""
}

// checkNoneClaim checks an Unmapped section that says every Go test in scope
// is cited: each test function in a file the matrix cites must be cited by a
// row of some matrix.
//
//nolint:cyclop,gocognit,gocyclo // one problem per way the document can be wrong
func (st *state) checkNoneClaim(m *Matrix, sec *Section) []Problem {
	claims := false
	says := false
	for _, line := range sec.Lines {
		if strings.HasPrefix(strings.TrimSpace(line), "None") {
			claims = true
		}
		if strings.Contains(line, "every Go test in scope is cited") {
			says = true
		}
	}
	if !claims || !says {
		return nil
	}
	files := map[string]bool{}
	for i := range m.Rows {
		r := &m.Rows[i]
		for _, c := range realCites(*r) {
			files[c.Path] = true
		}
	}
	paths := make([]string, 0, len(files))
	for p := range files {
		paths = append(paths, p)
	}
	sort.Strings(paths)
	var out []Problem
	for _, p := range paths {
		f, err := st.goIdx.file(p)
		if err != nil {
			continue
		}
		//nolint:nilaway // err is checked above, so f is set
		for _, fn := range f.Funcs {
			if !st.cited(p, fn) {
				out = append(out, Problem{Rule: RuleUnmapped, File: m.Path, Line: sec.Line, Message: fmt.Sprintf("%s (%s:%d) is not cited by any row, but this section says every Go test in scope is cited", fn.Name, p, fn.Start)})
			}
		}
	}
	return out
}

func (st *state) cited(path string, fn goFunc) bool {
	for _, c := range st.citedLines[path] {
		if c.Line >= fn.Start && c.Line <= fn.End {
			return true
		}
	}
	return false
}

// checkNAApproval checks that CODEOWNERS routes the coverage directory to a
// reviewer, which is how a not-applicable row gets founder approval.
func (st *state) checkNAApproval() []Problem {
	if !st.hasNARow() {
		return nil
	}
	path, text, err := st.readCodeowners()
	if err != nil {
		return []Problem{{Rule: RuleNAApproval, File: st.opts.CoverageDir, Message: "not-applicable rows need approval, but no CODEOWNERS file was found next to the coverage directory; add a rule that gives the coverage directory an owner"}}
	}
	if !codeownersCovers(text, filepath.Base(absOr(st.opts.CoverageDir))) {
		return []Problem{{Rule: RuleNAApproval, File: path, Message: "not-applicable rows need approval, but no CODEOWNERS rule gives the coverage directory an owner"}}
	}
	return nil
}

func (st *state) hasNARow() bool {
	for _, m := range st.matrices {
		for i := range m.Rows {
			r := &m.Rows[i]
			if r.Mark == markNA {
				return true
			}
		}
	}
	return false
}

func absOr(p string) string {
	if abs, err := filepath.Abs(p); err == nil {
		return abs
	}
	return p
}

func (st *state) readCodeowners() (path, text string, err error) {
	candidates := []string{st.opts.CodeownersFile}
	if st.opts.CodeownersFile == "" {
		root := filepath.Join(absOr(st.opts.CoverageDir), "..")
		candidates = []string{
			filepath.Join(root, ".github", "CODEOWNERS"),
			filepath.Join(root, "CODEOWNERS"),
			filepath.Join(root, "docs", "CODEOWNERS"),
		}
	}
	for _, c := range candidates {
		data, err := os.ReadFile(c)
		if err == nil {
			return c, string(data), nil
		}
	}
	return "", "", fs.ErrNotExist
}

// codeownersCovers reports whether the last CODEOWNERS rule that matches the
// directory named dir has at least one owner.
func codeownersCovers(text, dir string) bool {
	covered := false
	for line := range strings.SplitSeq(text, "\n") {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		fields := strings.Fields(line)
		if !patternCoversDir(fields[0], dir) {
			continue
		}
		covered = false
		for _, o := range fields[1:] {
			if strings.HasPrefix(o, "#") {
				break
			}
			if strings.Contains(o, "@") {
				covered = true
			}
		}
	}
	return covered
}

func patternCoversDir(pattern, dir string) bool {
	p := strings.Trim(pattern, "/")
	switch {
	case p == "*" || p == "**":
		return true
	case p == dir, p == "docs/"+dir, p == "**/"+dir:
		return true
	case strings.HasPrefix(p, dir+"/"), strings.HasPrefix(p, "docs/"+dir+"/"):
		return true
	}
	return false
}
