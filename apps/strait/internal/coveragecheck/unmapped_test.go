package coveragecheck

import (
	"testing"
)

func TestUnmapped(t *testing.T) {
	t.Parallel()

	t.Run("TOOL-049 a test listed as unmapped and cited by a row fails", func(t *testing.T) {
		t.Parallel()

		f := newFixture(t)
		f.spec("beta").Unmapped = "- `internal/alpha/alpha_test.go:6` (one test): not mapped.\n"
		f.write()
		requireProblem(t, f.check(), RuleUnmapped, "beta.md", "internal/alpha/alpha_test.go:6", "row ALPHA-001 cites it")
	})

	t.Run("TOOL-049 a line anywhere in a cited test counts as the same test", func(t *testing.T) {
		t.Parallel()

		f := newFixture(t)
		f.spec("beta").Unmapped = "- `internal/alpha/alpha_test.go:5` (the function line): not mapped.\n"
		f.write()
		requireProblem(t, f.check(), RuleUnmapped, "row ALPHA-001 cites it")
	})

	t.Run("TOOL-049 a test listed as unmapped and cited by no row passes", func(t *testing.T) {
		t.Parallel()

		f := newFixture(t)
		f.spec("beta").Unmapped = "- `internal/alpha/alpha_test.go:13` (one test): not mapped.\n"
		f.write()
		requireNoRule(t, f.check(), RuleUnmapped)
	})

	t.Run("TOOL-049 a file listed without a line is not checked", func(t *testing.T) {
		t.Parallel()

		f := newFixture(t)
		f.spec("beta").Unmapped = "- `internal/alpha/alpha_test.go` (other tests): not mapped.\n"
		f.write()
		requireNoRule(t, f.check(), RuleUnmapped)
	})

	t.Run("TOOL-049 a none claim with an uncited test fails", func(t *testing.T) {
		t.Parallel()

		f := newFixture(t)
		f.spec("alpha").Unmapped = "None: every Go test in scope is cited by a row."
		f.write()
		requireProblem(t, f.check(), RuleUnmapped, "alpha.md", "TestUncited", "internal/alpha/alpha_test.go:13")
	})

	t.Run("TOOL-049 a none claim passes when every test in scope is cited", func(t *testing.T) {
		t.Parallel()

		f := newFixture(t)
		a := f.spec("alpha")
		a.Unmapped = "None: every Go test in scope is cited by a row."
		a.Rows[1].Test += "; " + f.cite("internal/alpha/alpha_test.go", "func TestUncited", "unit")
		f.write()
		requireNoRule(t, f.check(), RuleUnmapped)
	})

	t.Run("TOOL-049 a citation from another matrix counts for the none claim", func(t *testing.T) {
		t.Parallel()

		f := newFixture(t)
		f.spec("alpha").Unmapped = "None: every Go test in scope is cited by a row."
		f.spec("beta").Rows[0].Test += "; " + f.cite("internal/alpha/alpha_test.go", "func TestUncited", "unit")
		f.write()
		requireNoRule(t, f.check(), RuleUnmapped)
	})

	t.Run("TOOL-049 a section that only says none is not a claim about scope", func(t *testing.T) {
		t.Parallel()

		f := newFixture(t)
		f.spec("alpha").Unmapped = "None. No Go test covers this module."
		f.write()
		requireNoRule(t, f.check(), RuleUnmapped)
	})
}
