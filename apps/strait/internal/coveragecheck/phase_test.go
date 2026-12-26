package coveragecheck

import (
	"testing"
)

func TestPhases(t *testing.T) {
	t.Parallel()

	for _, phase := range []string{"P0", "P1", "P2", "P3", "P4", "P5", "P6", "P7", "P8", "P9", "G", "M1+", "M2", "M3"} {
		t.Run("TOOL-047 phase "+phase+" is valid", func(t *testing.T) {
			t.Parallel()

			f := newFixture(t)
			f.spec("beta").Rows[0].Phase = phase
			f.write()
			requireNoRule(t, f.check(), RulePhase)
		})
	}

	for _, phase := range []string{"P10", "p1", "X", "", "P", "M1", "M4", "G1"} {
		t.Run("TOOL-047 phase "+phase+" is rejected", func(t *testing.T) {
			t.Parallel()

			f := newFixture(t)
			f.spec("beta").Rows[0].Phase = phase
			f.write()
			requireProblem(t, f.check(), RulePhase, "beta.md", "BETA-001", "is not one of P0 to P9")
		})
	}

	t.Run("TOOL-047 the v2 column takes only stays, changes, or new", func(t *testing.T) {
		t.Parallel()

		f := newFixture(t)
		f.spec("beta").Rows[0].V2 = "maybe"
		f.write()
		requireProblem(t, f.check(), RuleRowFormat, "BETA-001", "must be stays, changes, or new")
	})
}
