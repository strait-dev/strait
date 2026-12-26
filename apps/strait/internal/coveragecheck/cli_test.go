package coveragecheck

import (
	"bytes"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func runCLI(t *testing.T, args ...string) (code int, stdout, stderr string) {
	t.Helper()
	var out, errOut bytes.Buffer
	code = Run(args, &out, &errOut)
	return code, out.String(), errOut.String()
}

func TestCLI(t *testing.T) {
	t.Parallel()

	t.Run("TOOL-052 a clean run exits 0 and says so", func(t *testing.T) {
		t.Parallel()

		f := newFixture(t)
		code, out, _ := runCLI(t, "-coverage", f.coverage, "-src", f.src)
		assert.Equal(t, 0, code, out)
		assert.Contains(t, out, "coveragecheck: ok, 2 matrices, 5 rows")
	})

	t.Run("TOOL-052 any problem exits 1 and prints it as file:line [rule] message", func(t *testing.T) {
		t.Parallel()

		f := newFixture(t)
		f.edit("coverage/alpha.md", "(33%)", "(34%)")
		code, out, _ := runCLI(t, "-coverage", f.coverage, "-src", f.src)
		assert.Equal(t, 1, code)
		assert.Contains(t, out, "alpha.md:")
		assert.Contains(t, out, "[summary]")
		assert.Contains(t, out, "coveragecheck: FAIL, 1 problems")
		assert.Contains(t, out, "problems by rule: summary 1")
	})

	t.Run("TOOL-052 only the first 20 problems are printed", func(t *testing.T) {
		t.Parallel()

		f := newFixture(t)
		a := f.spec("alpha")
		for i := range 30 {
			a.Rows = append(a.Rows, rowSpec{
				ID: fmt.Sprintf("ALPHA-%03d", 100+i), Scenario: "s", Expected: "ok", Phase: "P99", V2: "new",
				Mark: markMissing, Note: "new", Test: "none",
			})
		}
		f.write()
		code, out, _ := runCLI(t, "-coverage", f.coverage, "-src", f.src)
		assert.Equal(t, 1, code)
		assert.Equal(t, 20, strings.Count(out, "[phase]"), "twenty problems are printed")
		assert.Contains(t, out, "... and ")
		assert.Contains(t, out, " more problems not shown")
	})

	t.Run("TOOL-052 -max 0 prints every problem", func(t *testing.T) {
		t.Parallel()

		f := newFixture(t)
		a := f.spec("alpha")
		for i := range 25 {
			a.Rows = append(a.Rows, rowSpec{
				ID: fmt.Sprintf("ALPHA-%03d", 100+i), Scenario: "s", Expected: "ok", Phase: "P99", V2: "new",
				Mark: markMissing, Note: "new", Test: "none",
			})
		}
		f.write()
		_, out, _ := runCLI(t, "-coverage", f.coverage, "-src", f.src, "-max", "0")
		assert.Equal(t, 25, strings.Count(out, "[phase]"))
		assert.NotContains(t, out, "more problems not shown")
	})

	t.Run("TOOL-052 a missing coverage directory exits 1", func(t *testing.T) {
		t.Parallel()

		f := newFixture(t)
		code, out, _ := runCLI(t, "-coverage", f.root+"/nowhere", "-src", f.src)
		assert.Equal(t, 1, code)
		assert.Contains(t, out, "cannot read the coverage directory")
	})

	t.Run("TOOL-052 a missing Go source root exits 1", func(t *testing.T) {
		t.Parallel()

		f := newFixture(t)
		code, out, _ := runCLI(t, "-coverage", f.coverage, "-src", f.root+"/nowhere")
		assert.Equal(t, 1, code)
		assert.Contains(t, out, "the Go source root is not a readable directory")
	})

	t.Run("TOOL-052 a missing flag exits 2 with the usage", func(t *testing.T) {
		t.Parallel()

		code, _, errOut := runCLI(t, "-coverage", "x")
		assert.Equal(t, 2, code)
		assert.Contains(t, errOut, "usage: coveragecheck")
	})

	t.Run("TOOL-052 an unknown flag exits 2", func(t *testing.T) {
		t.Parallel()

		code, _, _ := runCLI(t, "-nope")
		assert.Equal(t, 2, code)
	})

	t.Run("TOOL-052 -skip drops the named rules and rejects unknown ones", func(t *testing.T) {
		t.Parallel()

		f := newFixture(t)
		f.edit("coverage/alpha.md", "(33%)", "(34%)")
		code, out, _ := runCLI(t, "-coverage", f.coverage, "-src", f.src, "-skip", "summary")
		assert.Equal(t, 0, code, out)

		code, _, errOut := runCLI(t, "-coverage", f.coverage, "-src", f.src, "-skip", "nonsense")
		assert.Equal(t, 2, code)
		assert.Contains(t, errOut, `unknown rule "nonsense"`)
	})

	t.Run("TOOL-052 problems are sorted by file, line, and rule", func(t *testing.T) {
		t.Parallel()

		f := newFixture(t)
		f.edit("coverage/beta.md", "(100%)", "(99%)")
		f.edit("coverage/alpha.md", "(33%)", "(34%)")
		res := f.check()
		require.GreaterOrEqual(t, len(res.Problems), 2)
		for i := 1; i < len(res.Problems); i++ {
			a, b := res.Problems[i-1], res.Problems[i]
			assert.LessOrEqual(t, a.File+fmt.Sprintf("%08d", a.Line), b.File+fmt.Sprintf("%08d", b.Line))
		}
	})

	t.Run("TOOL-052 about 700 rows are checked in well under 10 seconds", func(t *testing.T) {
		t.Parallel()

		root := t.TempDir()
		big := &fixture{t: t, root: root, coverage: root + "/coverage", src: root + "/src"}
		const files, perFile = 7, 100
		prefixes := make([]string, files)
		for i := range prefixes {
			prefixes[i] = strings.Repeat(string(rune('A'+i)), 3) + "X"
		}
		big.writeFile("coverage/conventions.md", "- Each file has a prefix: `"+strings.Join(prefixes, "`, `")+"`.\n")
		for i, prefix := range prefixes {
			var src strings.Builder
			src.WriteString("package gen\n\nimport \"testing\"\n\nfunc TestAll(t *testing.T) {\n")
			spec := &matrixSpec{Name: strings.ToLower(prefix)}
			for n := 1; n <= perFile; n++ {
				id := fmt.Sprintf("%s-%03d", prefix, n)
				fmt.Fprintf(&src, "\tt.Run(%q, func(t *testing.T) {})\n", id+" scenario")
				// The first test line is line 6.
				spec.Rows = append(spec.Rows, rowSpec{
					ID: id, Scenario: "s", Expected: "ok", Phase: fmt.Sprintf("P%d", n%10), V2: "stays",
					Mark: markCovered, Test: fmt.Sprintf("internal/gen%d/gen_test.go:%d (unit)", i, 5+n),
				})
			}
			src.WriteString("}\n")
			big.writeFile(fmt.Sprintf("src/internal/gen%d/gen_test.go", i), src.String())
			big.specs = append(big.specs, spec)
		}
		big.write()

		start := time.Now()
		code, out, _ := runCLI(t, "-coverage", big.coverage, "-src", big.src)
		elapsed := time.Since(start)
		assert.Equal(t, 0, code, out)
		assert.Less(t, elapsed, 10*time.Second)
		assert.Contains(t, out, "700 rows")
	})
}
