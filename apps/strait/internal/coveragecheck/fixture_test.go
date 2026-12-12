package coveragecheck

import (
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The fixtures use the prefixes ALPHA, BETA, GAMMA, and DELTA. No real matrix
// uses them, so a scan of apps/strait never mistakes a fixture ID in these
// tests for an orphan test ID.

// rowSpec is one matrix row.
type rowSpec struct {
	ID       string
	Scenario string
	Expected string
	Phase    string
	V2       string
	Mark     string
	Note     string
	Test     string
}

// matrixSpec is one matrix file. render writes summary counts that equal the
// rows, so a test that wants a wrong count edits the rendered text.
type matrixSpec struct {
	Name      string
	Rows      []rowSpec
	Retired   []string
	Questions []string
	Unmapped  string
}

func (s matrixSpec) counts() (covered, partial, missing, na int) {
	for i := range s.Rows {
		r := &s.Rows[i]
		switch r.Mark {
		case markCovered:
			covered++
		case markPartial:
			partial++
		case markMissing:
			missing++
		case markNA:
			na++
		}
	}
	return
}

func tally(vals []string) string {
	c := map[string]int{}
	for _, v := range vals {
		c[v]++
	}
	return formatCounts(c, " \u00b7 ")
}

func (s matrixSpec) render() string {
	covered, partial, missing, na := s.counts()
	denominator := len(s.Rows) - na
	phases := make([]string, len(s.Rows))
	v2s := make([]string, len(s.Rows))
	for i := range s.Rows {
		r := &s.Rows[i]
		phases[i], v2s[i] = r.Phase, r.V2
	}
	var b strings.Builder
	title := strings.ToUpper(s.Name[:1]) + s.Name[1:]
	fmt.Fprintf(&b, "# %s coverage matrix\n\n_Last updated: 2026-12-06 \u00b7 Scope: fixture_\n\n", title)
	fmt.Fprintf(&b, "## Summary\n\n| %s Covered | %s Partial | %s Missing | %s N/A | Coverage |\n|---|---|---|---|---|\n", markCovered, markPartial, markMissing, markNA)
	fmt.Fprintf(&b, "| %d | %d | %d | %d | %d / %d (%d%%) |\n\n", covered, partial, missing, na, covered, denominator, coveragePercent(covered, denominator))
	fmt.Fprintf(&b, "Total scenarios: %d (retired: %d, listed under Retired). Coverage = Covered / (total - N/A).\n\n", len(s.Rows), len(s.Retired))
	fmt.Fprintf(&b, "By phase: %s\n\nBy v2 change: %s\n\n", tally(phases), tally(v2s))
	b.WriteString("## Dimensions\n\n| Dimension | Values | Source |\n|---|---|---|\n| d | v | s |\n\n")
	b.WriteString("## Matrix\n\n| ID | Scenario | Conditions | Expected | Phase | v2 | Status | Test |\n|---|---|---|---|---|---|---|---|\n")
	for i := range s.Rows {
		r := &s.Rows[i]
		status := r.Mark
		if r.Note != "" {
			status += " " + r.Note
		}
		fmt.Fprintf(&b, "| %s | %s | c=1 | %s | %s | %s | %s | %s |\n", r.ID, r.Scenario, r.Expected, r.Phase, r.V2, status, r.Test)
	}
	b.WriteString("\n## Gaps\n\nNone.\n\n## Unmapped tests\n\n")
	if s.Unmapped == "" {
		b.WriteString("None.\n")
	} else {
		b.WriteString(s.Unmapped + "\n")
	}
	b.WriteString("\n## Retired\n\n| ID | Scenario | Retired on | Reason |\n|---|---|---|---|\n")
	for _, id := range s.Retired {
		fmt.Fprintf(&b, "| %s | gone | 2026-12-03 | removed |\n", id)
	}
	b.WriteString("\n## Notes\n\nFixture.\n\n## Open questions\n\n")
	if len(s.Questions) == 0 {
		b.WriteString("None.\n")
	}
	for _, q := range s.Questions {
		fmt.Fprintf(&b, "- **%s.** A question.\n", q)
	}
	return b.String()
}

// renderIndex writes a README whose counts equal the specs.
func renderIndex(specs []matrixSpec) string {
	var b strings.Builder
	var rows, covered, partial, missing, na, questions int
	phaseRows := map[string]int{}
	phaseCovered := map[string]int{}
	for _, s := range specs {
		c, p, m, n := s.counts()
		rows += len(s.Rows)
		covered, partial, missing, na = covered+c, partial+p, missing+m, na+n
		questions += len(s.Questions)
		for i := range s.Rows {
			r := &s.Rows[i]
			phaseRows[r.Phase]++
			if r.Mark == markCovered {
				phaseCovered[r.Phase]++
			}
		}
	}
	b.WriteString("# Coverage matrices\n\n## Totals\n\n")
	fmt.Fprintf(&b, "| Rows | %s | %s | %s | %s | Coverage | Open questions |\n|---|---|---|---|---|---|---|\n", markCovered, markPartial, markMissing, markNA)
	fmt.Fprintf(&b, "| %d | %d | %d | %d | %d | %d%% | %d |\n\n", rows, covered, partial, missing, na, coveragePercent(covered, rows-na), questions)
	b.WriteString("## By phase\n\n| Phase | Rows | Covered today | Work left |\n|---|---|---|---|\n")
	keys := make([]string, 0, len(phaseRows))
	for p := range phaseRows {
		keys = append(keys, p)
	}
	sort.Strings(keys)
	for _, p := range keys {
		fmt.Fprintf(&b, "| %s | %d | %d | %d |\n", p, phaseRows[p], phaseCovered[p], phaseRows[p]-phaseCovered[p])
	}
	b.WriteString("\n## By matrix\n\n")
	fmt.Fprintf(&b, "| File | Module | Rows | %s | %s | %s | %s | Coverage | Open questions | Rows by phase |\n|---|---|---|---|---|---|---|---|---|---|\n", markCovered, markPartial, markMissing, markNA)
	for _, s := range specs {
		c, p, m, n := s.counts()
		ph := map[string]int{}
		for i := range s.Rows {
			r := &s.Rows[i]
			ph[r.Phase]++
		}
		fmt.Fprintf(&b, "| [%s](%s.md) | %s | %d | %d | %d | %d | %d | %d%% | %d | %s |\n",
			s.Name, s.Name, s.Name, len(s.Rows), c, p, m, n, coveragePercent(c, len(s.Rows)-n), len(s.Questions), formatCounts(ph, ", "))
	}
	return b.String()
}

const conventionsText = "# How the coverage matrices work\n\n- Each file has a prefix: `ALPHA`, `BETA`,\n  `GAMMA`, `DELTA`.\n- Another bullet: `NOTAPREFIX` is not read.\n"

// fixture is a plan checkout with matrices and a Go source tree in a temp dir.
type fixture struct {
	t        *testing.T
	root     string
	coverage string
	src      string
	specs    []*matrixSpec
}

const alphaGo = `package alpha

import "testing"

func TestAlpha(t *testing.T) {
	t.Run("ALPHA-001 the first scenario", func(t *testing.T) {})
}

func TestBetaTable(t *testing.T) {
	t.Run("plain name", func(t *testing.T) {})
}

func TestUncited(t *testing.T) {}
`

// newFixture writes a clean checkout: alpha.md with one row of each status,
// beta.md with one covered row, a conventions file, open-questions.md, and a
// CODEOWNERS file.
func newFixture(t *testing.T) *fixture {
	t.Helper()
	root := t.TempDir()
	f := &fixture{t: t, root: root, coverage: filepath.Join(root, "coverage"), src: filepath.Join(root, "src")}
	f.writeFile("src/internal/alpha/alpha_test.go", alphaGo)
	f.writeFile("src/internal/beta/beta_test.go", "package beta\n\nimport \"testing\"\n\nfunc TestBETA001_Works(t *testing.T) {}\n")
	f.writeFile("coverage/conventions.md", conventionsText)
	f.writeFile("v2/open-questions.md", "# Open questions\n\n| ID | Question |\n|---|---|\n| ALPHA-Q1 | one |\n| ALPHA-QT2 | two |\n")
	f.writeFile(".github/CODEOWNERS", "# owners\n/coverage/ @founder\n")
	alphaTest := "internal/alpha/alpha_test.go"
	f.specs = []*matrixSpec{
		{
			Name: "alpha",
			Rows: []rowSpec{
				{ID: "ALPHA-001", Scenario: "first", Expected: "ok", Phase: "P2", V2: "stays", Mark: markCovered, Test: f.cite(alphaTest, "ALPHA-001 the first", "unit")},
				{ID: "ALPHA-002", Scenario: "second", Expected: "ok", Phase: "P2", V2: "stays", Mark: markPartial, Test: f.cite(alphaTest, "plain name", "unit") + "; gap: asserts less than the row says"},
				{ID: "ALPHA-003", Scenario: "third", Expected: "ok", Phase: "P3", V2: "new", Mark: markMissing, Note: "new", Test: "planned: internal/alpha/new_test.go (unit)"},
				{ID: "ALPHA-004", Scenario: "fourth", Expected: "ok", Phase: "P3", V2: "new", Mark: markNA, Note: "unreachable: the compiler forbids it", Test: "none"},
			},
			Questions: []string{"ALPHA-Q1", "ALPHA-QT2"},
		},
		{
			Name: "beta",
			Rows: []rowSpec{
				{ID: "BETA-001", Scenario: "only", Expected: "ok", Phase: "P2", V2: "stays", Mark: markCovered, Test: "internal/beta/beta_test.go:5 (unit)"},
			},
		},
	}
	f.write()
	return f
}

// cite returns "path:line (layer)" where line is the line of the first
// occurrence of needle in the file at path under src.
func (f *fixture) cite(path, needle, layer string) string {
	f.t.Helper()
	data, err := os.ReadFile(filepath.Join(f.src, filepath.FromSlash(path)))
	require.NoError(f.t, err)
	for i, line := range strings.Split(string(data), "\n") {
		if strings.Contains(line, needle) {
			return fmt.Sprintf("%s:%d (%s)", path, i+1, layer)
		}
	}
	require.Failf(f.t, "needle not found", "%q is not in %s", needle, path)
	return ""
}

func (f *fixture) writeFile(rel, content string) {
	f.t.Helper()
	path := filepath.Join(f.root, filepath.FromSlash(rel))
	require.NoError(f.t, os.MkdirAll(filepath.Dir(path), 0o750))
	require.NoError(f.t, os.WriteFile(path, []byte(content), 0o600))
}

// write renders every spec and the README into the coverage directory.
func (f *fixture) write() {
	f.t.Helper()
	list := make([]matrixSpec, len(f.specs))
	for i, s := range f.specs {
		list[i] = *s
		f.writeFile("coverage/"+s.Name+".md", s.render())
	}
	f.writeFile("coverage/README.md", renderIndex(list))
}

func (f *fixture) spec(name string) *matrixSpec {
	f.t.Helper()
	for _, s := range f.specs {
		if s.Name == name {
			return s
		}
	}
	require.Failf(f.t, "no such spec", "%s", name)
	return nil
}

// edit replaces old with new once in a file under the plan root and fails
// when old is absent.
func (f *fixture) edit(rel, old, replacement string) {
	f.t.Helper()
	path := filepath.Join(f.root, filepath.FromSlash(rel))
	data, err := os.ReadFile(path)
	require.NoError(f.t, err)
	require.Contains(f.t, string(data), old, "the edit target must exist in %s", rel)
	require.NoError(f.t, os.WriteFile(path, []byte(strings.Replace(string(data), old, replacement, 1)), 0o600))
}

func (f *fixture) check() Result {
	f.t.Helper()
	return Check(Options{CoverageDir: f.coverage, SrcDir: f.src})
}

// requireClean fails with every problem when the check is not clean.
func requireClean(t *testing.T, res Result) {
	t.Helper()
	if len(res.Problems) == 0 {
		return
	}
	lines := make([]string, len(res.Problems))
	for i, p := range res.Problems {
		lines[i] = p.String()
	}
	require.Failf(t, "expected a clean check", "%s", strings.Join(lines, "\n"))
}

// requireProblem fails unless a problem of the rule contains every fragment.
func requireProblem(t *testing.T, res Result, rule string, fragments ...string) Problem {
	t.Helper()
	for _, p := range res.Problems {
		if p.Rule != rule {
			continue
		}
		text := p.String()
		ok := true
		for _, frag := range fragments {
			if !strings.Contains(text, frag) {
				ok = false
				break
			}
		}
		if ok {
			return p
		}
	}
	lines := make([]string, len(res.Problems))
	for i, p := range res.Problems {
		lines[i] = p.String()
	}
	require.Failf(t, "problem not found", "want rule %q containing %q; got:\n%s", rule, fragments, strings.Join(lines, "\n"))
	return Problem{}
}

// requireNoRule fails when any problem has the rule.
func requireNoRule(t *testing.T, res Result, rule string) {
	t.Helper()
	for _, p := range res.Problems {
		assert.NotEqual(t, rule, p.Rule, "unexpected problem: %s", p)
	}
}

func TestFixtureIsClean(t *testing.T) {
	t.Parallel()

	f := newFixture(t)
	res := f.check()
	requireClean(t, res)
	assert.Equal(t, 2, res.Matrices)
	assert.Equal(t, 5, res.Rows)
}
