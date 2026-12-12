package coveragecheck

import (
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func (f *fixture) checkPhaseEnd(phase string) Result {
	f.t.Helper()
	return Check(Options{CoverageDir: f.coverage, SrcDir: f.src, PhaseEnd: phase})
}

func phaseEndRows(res Result) []string {
	var out []string
	for _, p := range res.Problems {
		if p.Rule == RulePhaseEnd {
			out = append(out, p.Row)
		}
	}
	return out
}

func TestPhaseEndGate(t *testing.T) {
	t.Parallel()

	t.Run("TOOL-051 an ordinary run passes with missing and partial rows", func(t *testing.T) {
		t.Parallel()

		requireClean(t, newFixture(t).check())
	})

	t.Run("TOOL-051 closing a phase lists its missing and partial rows", func(t *testing.T) {
		t.Parallel()

		f := newFixture(t)
		assert.Equal(t, []string{"ALPHA-002"}, phaseEndRows(f.checkPhaseEnd("P2")))
		assert.Equal(t, []string{"ALPHA-002", "ALPHA-003"}, phaseEndRows(f.checkPhaseEnd("P3")))
		requireProblem(t, f.checkPhaseEnd("P3"), RulePhaseEnd, "alpha.md:", "ALPHA-002", "is partial")
		requireProblem(t, f.checkPhaseEnd("P3"), RulePhaseEnd, "alpha.md:", "ALPHA-003", "is missing")
	})

	t.Run("TOOL-051 rows of later phases do not fail the gate", func(t *testing.T) {
		t.Parallel()

		requireClean(t, newFixture(t).checkPhaseEnd("P1"))
	})

	t.Run("TOOL-051 G ends after P8 and before P9", func(t *testing.T) {
		t.Parallel()

		f := newFixture(t)
		f.spec("alpha").Rows[2].Phase = "G"
		f.write()
		assert.NotContains(t, phaseEndRows(f.checkPhaseEnd("P8")), "ALPHA-003")
		assert.Contains(t, phaseEndRows(f.checkPhaseEnd("G")), "ALPHA-003")
		assert.Contains(t, phaseEndRows(f.checkPhaseEnd("P9")), "ALPHA-003")
	})

	t.Run("TOOL-051 every phase a row may hold has a place in the order", func(t *testing.T) {
		t.Parallel()

		require.Len(t, phaseOrder, len(phases))
		for _, p := range phaseOrder {
			assert.True(t, phases[p], p)
		}
	})

	t.Run("TOOL-051 the command fails the gate and lists every row", func(t *testing.T) {
		t.Parallel()

		f := newFixture(t)
		a := f.spec("alpha")
		for i := range 30 {
			a.Rows = append(a.Rows, rowSpec{
				ID: fmt.Sprintf("ALPHA-%03d", 100+i), Scenario: "s", Expected: "ok", Phase: "P3", V2: "new",
				Mark: markMissing, Note: "new", Test: "none",
			})
		}
		f.write()

		code, out, _ := runCLI(t, "-coverage", f.coverage, "-src", f.src)
		assert.Equal(t, 0, code, out)

		code, out, _ = runCLI(t, "-coverage", f.coverage, "-src", f.src, "-phase-end", "P3")
		assert.Equal(t, 1, code, out)
		assert.Equal(t, 32, strings.Count(out, "[phase-end]"))

		code, out, _ = runCLI(t, "-coverage", f.coverage, "-src", f.src, "-phase-end", "P3", "-max", "5")
		assert.Equal(t, 1, code)
		assert.Equal(t, 5, strings.Count(out, "[phase-end] ALPHA"))
	})

	t.Run("TOOL-051 an unknown phase is a bad command line", func(t *testing.T) {
		t.Parallel()

		f := newFixture(t)
		code, _, stderr := runCLI(t, "-coverage", f.coverage, "-src", f.src, "-phase-end", "P10")
		assert.Equal(t, 2, code)
		assert.Contains(t, stderr, "unknown phase")
		requireProblem(t, f.checkPhaseEnd("P10"), RuleInput, "unknown phase")
	})
}
