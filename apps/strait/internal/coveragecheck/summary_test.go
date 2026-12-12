package coveragecheck

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestSummary(t *testing.T) {
	t.Parallel()

	t.Run("TOOL-041 a summary that equals the rows passes", func(t *testing.T) {
		t.Parallel()

		f := newFixture(t)
		requireNoRule(t, f.check(), RuleSummary)
	})

	t.Run("TOOL-041 a wrong status count prints both numbers", func(t *testing.T) {
		t.Parallel()

		f := newFixture(t)
		f.edit("coverage/alpha.md", "| 1 | 1 | 1 | 1 | 1 / 3 (33%) |", "| 2 | 1 | 1 | 1 | 1 / 3 (33%) |")
		requireProblem(t, f.check(), RuleSummary, "alpha.md", "the summary says 2 covered but the rows have 1")
	})

	t.Run("TOOL-041 a wrong coverage fraction fails", func(t *testing.T) {
		t.Parallel()

		f := newFixture(t)
		f.edit("coverage/alpha.md", "1 / 3 (33%)", "1 / 4 (33%)")
		requireProblem(t, f.check(), RuleSummary, "alpha.md", "coverage reads 1 / 4", "1 / 3")
	})

	t.Run("TOOL-041 a wrong coverage percent fails", func(t *testing.T) {
		t.Parallel()

		f := newFixture(t)
		f.edit("coverage/alpha.md", "(33%)", "(34%)")
		requireProblem(t, f.check(), RuleSummary, "alpha.md", "percent is 34% but the rows give 33%")
	})

	t.Run("TOOL-041 a wrong total fails", func(t *testing.T) {
		t.Parallel()

		f := newFixture(t)
		f.edit("coverage/alpha.md", "Total scenarios: 4", "Total scenarios: 5")
		requireProblem(t, f.check(), RuleSummary, "alpha.md", "5 total scenarios but the matrix has 4 rows")
	})

	t.Run("TOOL-041 the Rows and Retired wording of the summary is read too", func(t *testing.T) {
		t.Parallel()

		f := newFixture(t)
		f.edit("coverage/alpha.md", "Total scenarios: 4 (retired: 0, listed under Retired).", "Rows: 4. Retired: 2.")
		requireProblem(t, f.check(), RuleSummary, "alpha.md", "2 retired but the Retired table has 0")
	})

	t.Run("TOOL-041 a wrong phase line fails", func(t *testing.T) {
		t.Parallel()

		f := newFixture(t)
		f.edit("coverage/alpha.md", "By phase: P2 2 \u00b7 P3 2", "By phase: P2 3 \u00b7 P3 1")
		requireProblem(t, f.check(), RuleSummary, "alpha.md", "By phase reads")
	})

	t.Run("TOOL-041 a wrong v2 line fails and zero entries are ignored", func(t *testing.T) {
		t.Parallel()

		f := newFixture(t)
		f.edit("coverage/alpha.md", "By v2 change: new 2 \u00b7 stays 2", "By v2: stays 2, changes 0, new 1")
		requireProblem(t, f.check(), RuleSummary, "alpha.md", "By v2 reads")
		f.edit("coverage/alpha.md", "By v2: stays 2, changes 0, new 1", "By v2: stays 2, changes 0, new 2.")
		requireNoRule(t, f.check(), RuleSummary)
	})

	t.Run("TOOL-041 a missing count table fails", func(t *testing.T) {
		t.Parallel()

		f := newFixture(t)
		f.edit("coverage/alpha.md", "| 1 | 1 | 1 | 1 | 1 / 3 (33%) |\n", "")
		requireProblem(t, f.check(), RuleSummary, "alpha.md", "no count table")
	})

	t.Run("TOOL-041 the percent rounds half to even as the recount script does", func(t *testing.T) {
		t.Parallel()

		assert.Equal(t, 12, coveragePercent(1, 8), "12.5 rounds to 12")
		assert.Equal(t, 38, coveragePercent(3, 8), "37.5 rounds to 38")
		assert.Equal(t, 0, coveragePercent(0, 0))
		assert.Equal(t, 100, coveragePercent(5, 5))
	})
}
